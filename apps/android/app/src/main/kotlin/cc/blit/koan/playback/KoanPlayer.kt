package cc.blit.koan.playback

import android.os.Looper
import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.DeviceInfo
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.common.SimpleBasePlayer
import androidx.media3.common.util.UnstableApi
import cc.blit.koan.engine.EngineMirror
import cc.blit.koan.ffi.KoanEngine
import cc.blit.koan.ffi.KoanException
import cc.blit.koan.ffi.OutputChoice
import cc.blit.koan.ffi.OutputsInfo
import cc.blit.koan.ffi.PlayState
import cc.blit.koan.ffi.QueueItem
import cc.blit.koan.ffi.RepeatMode
import cc.blit.koan.ui.library.text
import com.google.common.util.concurrent.Futures
import com.google.common.util.concurrent.ListenableFuture
import com.google.common.util.concurrent.SettableFuture
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch

/**
 * The engine as a Media3 `Player`, so a `MediaSession` can show it and drive it.
 *
 * Nothing plays through Media3: the engine owns decoding and output. This
 * player reports the engine's queue and playhead, and turns the session's
 * commands (the notification, headset buttons, Bluetooth, Android Auto) into
 * engine calls. While the music plays on a renderer that reports a volume, the
 * media session is a remote one. The phone's volume keys then set the volume of
 * the renderer, even with the screen off. It lives on the main looper, as
 * Media3 requires, and `scope` must run there too.
 */
@OptIn(UnstableApi::class)
class KoanPlayer(
    private val engine: EngineMirror,
    private val scope: CoroutineScope,
    /** `ArtProvider`'s, which names each item's artwork. */
    private val artAuthority: String,
    /** The id of the routing session for the renderer, if any. The media session carries it, so that the output switcher can find the routing session. */
    private val routing: StateFlow<String?>,
) : SimpleBasePlayer(Looper.getMainLooper()) {
    private var mapped = emptyList<QueueItem>()
    private var mappedItems = emptyList<MediaItemData>()

    /** The last requested volume, until the renderer reports its volume. While a volume key is held, each step starts from this value. */
    private var asked: Int? = null

    init {
        scope.launch {
            engine.outputs.map { rendererVolume(it) }.distinctUntilChanged().collect {
                asked = null
                invalidateState()
            }
        }
        scope.launch { routing.collect { invalidateState() } }
        scope.launch {
            // A session publishes a new state for every invalidation, and
            // controllers extrapolate the position themselves: an anchor that
            // only restates the last one (clock drift, a longer seekable
            // range) is no news to them.
            val moved = engine.playhead.distinctUntilChanged { old, new -> new.continues(old) }
            combine(engine.nowPlaying, engine.queue, moved) { _, _, _ -> }
                .collect { invalidateState() }
        }
    }

    override fun getState(): State {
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
        val volume = volume()
        return State.Builder()
            .setAvailableCommands(if (volume == null) COMMANDS else COMMANDS_WITH_VOLUME)
            .setDeviceInfo(if (volume == null) DeviceInfo.UNKNOWN else renderer(routing.value))
            .setDeviceVolume(volume ?: 0)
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
                .setMediaMetadata(
                    MediaMetadata.Builder()
                        .setTitle(item.title)
                        .setArtist(item.artistCredit.text)
                        .setAlbumTitle(item.album)
                        .setAlbumArtist(item.albumArtistCredit.text.takeIf { item.albumArtist.isNotEmpty() })
                        .setArtworkUri(ArtProvider.uri(artAuthority, item.albumId, item.trackId))
                        .setTrackNumber(item.trackNumber?.toInt())
                        .setDiscNumber(item.disc?.toInt())
                        .setIsPlayable(true)
                        .setIsBrowsable(false)
                        .build(),
                )
                .build(),
        )
        .setDurationUs(item.durationMs?.let { it.toLong() * 1000 } ?: C.TIME_UNSET)
        .build()

    override fun handleSetPlayWhenReady(playWhenReady: Boolean) =
        call { if (playWhenReady) resume() else pause() }

    override fun handleSeek(mediaItemIndex: Int, positionMs: Long, seekCommand: Int) = call {
        when (seekCommand) {
            COMMAND_SEEK_TO_NEXT, COMMAND_SEEK_TO_NEXT_MEDIA_ITEM -> next()
            COMMAND_SEEK_TO_PREVIOUS, COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM -> previous()
            COMMAND_SEEK_IN_CURRENT_MEDIA_ITEM -> seek(positionMs.coerceAtLeast(0).toULong())
            else -> engine.queue.value.items.getOrNull(mediaItemIndex)?.let { play(it.queueItemId) }
        }
    }

    override fun handleStop() = call { pause() }

    private fun volume() = rendererVolume(engine.outputs.value)?.let { asked ?: it }

    override fun handleSetDeviceVolume(deviceVolume: Int, flags: Int) = setVolume(deviceVolume)

    override fun handleIncreaseDeviceVolume(flags: Int) = setVolume((volume() ?: 0) + VOLUME_STEP)

    override fun handleDecreaseDeviceVolume(flags: Int) = setVolume((volume() ?: 0) - VOLUME_STEP)

    /** Muting a renderer does nothing: kōan has no control that shows the mute or turns it off. */
    override fun handleSetDeviceMuted(muted: Boolean, flags: Int): ListenableFuture<*> = Futures.immediateVoidFuture()

    private fun setVolume(to: Int): ListenableFuture<*> {
        val volume = to.coerceIn(0, MAX_VOLUME)
        asked = volume
        return call {
            try {
                setOutputVolume(volume.toUByte())
            } catch (e: KoanException) {
                asked = null
                throw e
            }
        }
    }

    override fun handleSetShuffleModeEnabled(shuffleModeEnabled: Boolean) = call { setShuffle(shuffleModeEnabled) }

    override fun handleSetRepeatMode(repeatMode: Int) = call { setRepeat(koanRepeat(repeatMode)) }

    override fun handleRelease(): ListenableFuture<*> = Futures.immediateVoidFuture()

    /** Run an engine call, settling the future once the engine has taken it. */
    private fun call(block: suspend KoanEngine.() -> Unit): ListenableFuture<*> {
        val done = SettableFuture.create<Unit>()
        scope.launch {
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
        return done
    }

    private companion object {
        val COMMANDS: Player.Commands = Player.Commands.Builder()
            .addAll(
                COMMAND_PLAY_PAUSE,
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

        val COMMANDS_WITH_VOLUME: Player.Commands = COMMANDS.buildUpon()
            .addAll(
                COMMAND_GET_DEVICE_VOLUME,
                COMMAND_SET_DEVICE_VOLUME_WITH_FLAGS,
                COMMAND_ADJUST_DEVICE_VOLUME_WITH_FLAGS,
            )
            .build()

        const val MAX_VOLUME = 100

        /** One press of a volume key, in percent. */
        const val VOLUME_STEP = 3

        fun renderer(routing: String?): DeviceInfo =
            DeviceInfo.Builder(DeviceInfo.PLAYBACK_TYPE_REMOTE).setMaxVolume(MAX_VOLUME).setRoutingControllerId(routing).build()
    }
}

/** The volume, 0–100, of the renderer that the device in view plays to. Null if it plays elsewhere or if the renderer reports no volume. */
internal fun rendererVolume(outputs: OutputsInfo?): Int? =
    outputs?.takeIf { it.current is OutputChoice.Renderer }?.volume?.toInt()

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
