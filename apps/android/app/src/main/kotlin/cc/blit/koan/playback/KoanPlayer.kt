package cc.blit.koan.playback

import android.os.Looper
import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.common.SimpleBasePlayer
import androidx.media3.common.util.UnstableApi
import cc.blit.koan.engine.EngineMirror
import cc.blit.koan.ffi.KoanEngine
import cc.blit.koan.ffi.PlayState
import cc.blit.koan.ffi.QueueItem
import cc.blit.koan.ffi.RepeatMode
import cc.blit.koan.ui.library.text
import com.google.common.util.concurrent.Futures
import com.google.common.util.concurrent.ListenableFuture
import com.google.common.util.concurrent.SettableFuture
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/**
 * The engine as a Media3 `Player`, so a `MediaSession` can show it and drive it.
 *
 * Nothing plays through Media3: the engine owns decoding and output. This
 * player reports the engine's queue and playhead, and turns the session's
 * commands (the notification, headset buttons, Bluetooth, Android Auto) into
 * engine calls. It lives on the main looper, as Media3 requires, and `scope`
 * must run there too.
 */
@OptIn(UnstableApi::class)
class KoanPlayer(
    private val engine: EngineMirror,
    private val scope: CoroutineScope,
    /** `ArtProvider`'s, which names each item's artwork. */
    private val artAuthority: String,
    /** Play a library selection from a position, or a voice request, and return the new queue item IDs. */
    private val playItem: suspend KoanEngine.(item: MediaItem, positionMs: ULong) -> List<String>,
) : SimpleBasePlayer(Looper.getMainLooper()) {
    private var mapped = emptyList<QueueItem>()
    private var mappedItems = emptyList<MediaItemData>()

    /** The job that starts a selection and waits for the engine to publish the queue. */
    private var starting: Job? = null

    /** The last play or pause request, until the engine reports it carried out. */
    private var asked: Boolean? = null

    /** The selection held while playback is paused, until the next play request. */
    private var chosen: Chosen? = null

    private data class Chosen(val item: MediaItem, val positionMs: Long)

    init {
        scope.launch {
            // A session publishes a new state for every invalidation, and
            // controllers extrapolate the position themselves: an anchor that
            // only restates the last one (clock drift, a longer seekable
            // range) is no news to them.
            val moved = engine.playhead.distinctUntilChanged { old, new -> new.continues(old) }
            combine(engine.nowPlaying, engine.queue, moved) { _, _, _ -> }
                .collect {
                    if (starting?.isActive != true) {
                        val playing = playing()
                        if (asked == playing) asked = null
                        // If playback starts in the app, the next play request resumes that queue.
                        if (playing && asked == null) chosen = null
                    }
                    invalidateState()
                }
        }
    }

    /** Whether the engine plays, or will once the current track has arrived. */
    private fun playing() = engine.nowPlaying.value.let { it?.state == PlayState.PLAYING || it?.state == PlayState.STOPPED && it.waiting }

    override fun getState(): State {
        chosen?.let { return pending(it) }
        val now = engine.nowPlaying.value
        val queue = engine.queue.value.items
        val playhead = engine.playhead.value
        val items = playlist(queue)
        val current = queue.indexOfFirst { it.queueItemId == now?.queueItemId }
        val state = when {
            items.isEmpty() -> STATE_IDLE
            current < 0 -> STATE_ENDED
            now?.waiting == true -> STATE_BUFFERING
            else -> STATE_READY
        }
        return State.Builder()
            .setAvailableCommands(COMMANDS)
            .setPlaylist(items)
            .setCurrentMediaItemIndex(current.coerceAtLeast(0))
            .setPlaybackState(state)
            .setPlayWhenReady(now?.state == PlayState.PLAYING, PLAY_WHEN_READY_CHANGE_REASON_USER_REQUEST)
            .setShuffleModeEnabled(now?.shuffle == true)
            .setRepeatMode(mediaRepeat(now?.repeatMode ?: RepeatMode.OFF))
            .setContentPositionMs(
                PositionSupplier { playhead.positionAt(durationMs = now?.durationMs?.toLong() ?: 0) },
            )
            .build()
    }

    /**
     * The queue as Media3 items. A patch replaces only the rows it carries and
     * keeps every other row the same object in the same place, so only those
     * rows are mapped again; a queue sent whole is mapped whole.
     */
    private fun playlist(queue: List<QueueItem>): List<MediaItemData> {
        if (queue === mapped) return mappedItems
        val previous = mapped
        val previousItems = mappedItems
        mappedItems = queue.mapIndexed { i, item -> if (previous.getOrNull(i) === item) previousItems[i] else itemData(item) }
        mapped = queue
        return mappedItems
    }

    private fun itemData(item: QueueItem) = MediaItemData.Builder(item.queueItemId)
        .setMediaItem(
            MediaItem.Builder()
                .setMediaId(item.queueItemId)
                .setMediaMetadata(item.metadata(artAuthority))
                .build(),
        )
        .setDurationUs(item.durationMs?.let { it.toLong() * 1000 } ?: C.TIME_UNSET)
        .build()

    /** A held selection as the only item, so controllers show it and seek in it. */
    private fun pending(chosen: Chosen): State = State.Builder()
        .setAvailableCommands(COMMANDS)
        .setPlaylist(listOf(MediaItemData.Builder("chosen").setMediaItem(chosen.item).build()))
        .setPlaybackState(STATE_READY)
        .setPlayWhenReady(false, PLAY_WHEN_READY_CHANGE_REASON_USER_REQUEST)
        .setContentPositionMs(chosen.positionMs)
        .build()

    override fun handleSetPlayWhenReady(playWhenReady: Boolean): ListenableFuture<*> {
        if (playWhenReady) chosen?.let { return start(it) }
        val starting = starting?.takeIf { it.isActive }
        asked = playWhenReady.takeIf { starting != null || it != playing() }
        // Resuming now could play the previous track. The selection carries out
        // the latest request once the new queue appears or the wait expires.
        if (starting != null) return call { starting.join() }
        return call { if (playWhenReady) resume() else pause() }
    }

    /** The engine opens the track when playback starts, so Media3 has nothing to prepare. */
    override fun handlePrepare(): ListenableFuture<*> = Futures.immediateVoidFuture()

    /**
     * A single Media3 item can represent a whole record or playlist.
     * Asking the engine to build the queue also starts playback. While paused,
     * keep the selection here until the controller requests playback.
     */
    override fun handleSetMediaItems(mediaItems: List<MediaItem>, startIndex: Int, startPositionMs: Long): ListenableFuture<*> {
        val item = Chosen(mediaItems.firstOrNull() ?: return Futures.immediateVoidFuture(), startPositionMs.coerceAtLeast(0))
        if (asked ?: playing()) return start(item)
        chosen = item
        return Futures.immediateVoidFuture()
    }

    /**
     * Wait up to two seconds for the new queue to appear so Media3 does not
     * redisplay the previous queue meanwhile.
     */
    private fun start(item: Chosen): ListenableFuture<*> {
        chosen = null
        asked = true
        val before = starting
        before?.cancel()
        return call({ starting = it }) {
            before?.join()
            val old = engine.queue.value.items.mapTo(HashSet()) { it.queueItemId }
            val target = engine.devices.value.target
            val made = try {
                playItem(item.item, item.positionMs.toULong()).firstOrNull()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Honour a pause on the previous queue, which carries on.
                if (asked == true) asked = null
                carryOut(target)
                throw e
            }
            if (made != null) {
                withTimeoutOrNull(SHOWN_WITHIN) {
                    engine.nowPlaying.combine(engine.queue) { now, queue ->
                        val ids = queue.items.map { it.queueItemId }
                        // The controlled device assigns its own queue item IDs,
                        // so its new queue is one with none of the old IDs.
                        val new = if (target != null) ids.none { it in old } else made in ids
                        new && now?.queueItemId in ids
                    }.first { it }
                }
            }
            carryOut(target)
        }
    }

    /** Pause if that was asked while the selection was starting, unless another device is controlled since. */
    private suspend fun KoanEngine.carryOut(target: String?) {
        // From here a play request goes to the engine, after this pause.
        starting = null
        if (asked == false && engine.devices.value.target == target) pause()
        if (asked == playing()) asked = null
    }

    override fun handleSeek(mediaItemIndex: Int, positionMs: Long, seekCommand: Int): ListenableFuture<*> {
        val held = chosen ?: return seekInQueue(mediaItemIndex, positionMs, seekCommand)
        chosen = held.copy(positionMs = positionMs.coerceAtLeast(0))
        return Futures.immediateVoidFuture()
    }

    private fun seekInQueue(mediaItemIndex: Int, positionMs: Long, seekCommand: Int) = call {
        // Wait for a pending selection so the seek applies to the new queue.
        starting?.join()
        when (seekCommand) {
            COMMAND_SEEK_TO_NEXT, COMMAND_SEEK_TO_NEXT_MEDIA_ITEM -> next()
            COMMAND_SEEK_TO_PREVIOUS, COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM -> previous()
            COMMAND_SEEK_IN_CURRENT_MEDIA_ITEM -> seek(positionMs.coerceAtLeast(0).toULong())
            else -> engine.queue.value.items.getOrNull(mediaItemIndex)?.let { play(it.queueItemId) }
        }
    }

    override fun handleStop() = handleSetPlayWhenReady(false)

    override fun handleSetShuffleModeEnabled(shuffleModeEnabled: Boolean) = call { setShuffle(shuffleModeEnabled) }

    override fun handleSetRepeatMode(repeatMode: Int) = call { setRepeat(koanRepeat(repeatMode)) }

    override fun handleRelease(): ListenableFuture<*> = Futures.immediateVoidFuture()

    /** Run an engine call, settling the future once the engine has taken it. */
    private fun call(started: (Job) -> Unit = {}, block: suspend KoanEngine.() -> Unit): ListenableFuture<*> {
        val done = SettableFuture.create<Unit>()
        val job = scope.launch(start = CoroutineStart.LAZY) {
            try {
                engine.engine().block()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                engine.report(e)
            } finally {
                done.set(Unit)
            }
        }
        // A job cancelled before it starts never reaches `finally`. Complete its future here.
        job.invokeOnCompletion { done.set(Unit) }
        started(job)
        job.start()
        return done
    }

    private companion object {
        /** Maximum wait for the engine to publish a replacement queue. */
        val SHOWN_WITHIN = 2.seconds

        val COMMANDS: Player.Commands = Player.Commands.Builder()
            .addAll(
                COMMAND_PLAY_PAUSE,
                COMMAND_PREPARE,
                COMMAND_SET_MEDIA_ITEM,
                COMMAND_STOP,
                COMMAND_SET_SHUFFLE_MODE,
                COMMAND_SET_REPEAT_MODE,
                COMMAND_SEEK_IN_CURRENT_MEDIA_ITEM,
                COMMAND_SEEK_TO_NEXT,
                COMMAND_SEEK_TO_NEXT_MEDIA_ITEM,
                COMMAND_SEEK_TO_PREVIOUS,
                COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM,
                COMMAND_SEEK_TO_MEDIA_ITEM,
                COMMAND_GET_CURRENT_MEDIA_ITEM,
                COMMAND_GET_TIMELINE,
                COMMAND_GET_METADATA,
                COMMAND_RELEASE,
            )
            .build()
    }
}

/** Track metadata for the system's media controls and Android Auto. */
internal fun QueueItem.metadata(artAuthority: String): MediaMetadata = MediaMetadata.Builder()
    .setTitle(title)
    .setArtist(artistCredit.text)
    .setAlbumTitle(album)
    .setAlbumArtist(albumArtistCredit.text.takeIf { albumArtist.isNotEmpty() })
    .setArtworkUri(ArtProvider.uri(artAuthority, albumId, trackId))
    .setTrackNumber(trackNumber?.toInt())
    .setDiscNumber(disc?.toInt())
    .setIsPlayable(true)
    .setIsBrowsable(false)
    .build()

/** The engine's repeat as Media3 names it: the queue is Media3's "all". */
internal fun mediaRepeat(mode: RepeatMode) = when (mode) {
    RepeatMode.OFF -> Player.REPEAT_MODE_OFF
    RepeatMode.QUEUE -> Player.REPEAT_MODE_ALL
    RepeatMode.ONE -> Player.REPEAT_MODE_ONE
}

internal fun koanRepeat(@Player.RepeatMode mode: Int) = when (mode) {
    Player.REPEAT_MODE_ALL -> RepeatMode.QUEUE
    Player.REPEAT_MODE_ONE -> RepeatMode.ONE
    else -> RepeatMode.OFF
}
