package cc.blit.koan.playback

import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.util.UnstableApi
import androidx.media3.session.LibraryResult
import androidx.media3.session.MediaLibraryService.LibraryParams
import androidx.media3.session.MediaLibraryService.MediaLibrarySession
import androidx.media3.session.MediaSession
import androidx.media3.session.MediaSession.MediaItemsWithStartPosition
import androidx.media3.session.SessionError
import cc.blit.koan.engine.EngineMirror
import cc.blit.koan.ffi.KoanEngineInterface
import com.google.common.collect.ImmutableList
import com.google.common.util.concurrent.Futures
import com.google.common.util.concurrent.ListenableFuture
import com.google.common.util.concurrent.SettableFuture
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Handles browsing, search, playback requests and queue resumption.
 *
 * Any app may connect and control playback. To keep listening history
 * private, only apps trusted to control media and verified Android Auto
 * and Android Automotive OS controllers may browse the library.
 */
@OptIn(UnstableApi::class)
class LibraryCallback(
    private val mirror: EngineMirror,
    private val scope: CoroutineScope,
    private val library: CarLibrary,
) : MediaLibrarySession.Callback {
    /** A tap returns only the media ID. Keep the metadata to display until playback starts. */
    private val listed = ConcurrentHashMap<String, MediaItem>()

    /** Parent IDs to notify when the library or listening history changes. */
    private val parents: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /** Notify subscribers two seconds after the last library or listening history change. */
    @kotlin.OptIn(FlowPreview::class)
    fun follow(session: MediaLibrarySession) = scope.launch {
        combine(mirror.library, mirror.history) { l, h -> l to h }.drop(1)
            // Clear stale metadata immediately, before delaying the notifications.
            .onEach { listed.clear() }
            .debounce(2.seconds)
            // The new child count is unknown until the next listing.
            .collect { parents.forEach { session.notifyChildrenChanged(it, Int.MAX_VALUE, null) } }
    }

    override fun onGetLibraryRoot(session: MediaLibrarySession, browser: MediaSession.ControllerInfo, params: LibraryParams?) =
        Futures.immediateFuture(
            if (mayBrowse(session, browser)) LibraryResult.ofItem(library.root(), params) else refused(),
        )

    override fun onGetItem(session: MediaLibrarySession, browser: MediaSession.ControllerInfo, mediaId: String) =
        answer(session, browser) { engine ->
            (listed[mediaId] ?: library.item(engine, mediaId))?.let { LibraryResult.ofItem(it, null) }
                ?: LibraryResult.ofError(SessionError.ERROR_BAD_VALUE)
        }

    override fun onGetChildren(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        parentId: String,
        page: Int,
        pageSize: Int,
        params: LibraryParams?,
    ) = answer(session, browser) { engine ->
        val seen = versions()
        val children = library.children(engine, parentId)
        if (children == null) {
            LibraryResult.ofError(SessionError.ERROR_BAD_VALUE)
        } else {
            parents += parentId
            LibraryResult.ofItemList(remember(children, seen).page(page, pageSize), params)
        }
    }

    override fun onSearch(session: MediaLibrarySession, browser: MediaSession.ControllerInfo, query: String, params: LibraryParams?) =
        answer(session, browser) { engine ->
            session.notifySearchResultChanged(browser, query, library.search(engine, query).size, params)
            LibraryResult.ofVoid()
        }

    override fun onGetSearchResult(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        query: String,
        page: Int,
        pageSize: Int,
        params: LibraryParams?,
    ) = answer(session, browser) { engine ->
        val seen = versions()
        LibraryResult.ofItemList(remember(library.search(engine, query), seen).page(page, pageSize), params)
    }

    /**
     * Pass only the selected item to `KoanPlayer.handleSetMediaItems`.
     * The engine decides which tracks belong in the queue.
     */
    override fun onSetMediaItems(
        session: MediaSession,
        controller: MediaSession.ControllerInfo,
        mediaItems: List<MediaItem>,
        startIndex: Int,
        startPositionMs: Long,
    ): ListenableFuture<MediaItemsWithStartPosition> {
        val asked = mediaItems.getOrNull(startIndex.coerceAtLeast(0))
            ?: return Futures.immediateFailedFuture(IllegalArgumentException("nothing to play"))
        return Futures.immediateFuture(only(listed[asked.mediaId] ?: asked, startPositionMs))
    }

    /**
     * Media3 can request resumption while the engine is restoring the last
     * queue at startup. Wait up to five seconds for a queue item to appear.
     */
    override fun onPlaybackResumption(
        session: MediaSession,
        controller: MediaSession.ControllerInfo,
        isForPlayback: Boolean,
    ): ListenableFuture<MediaItemsWithStartPosition> = future {
        val restored = withTimeoutOrNull(RESTORED_WITHIN) {
            combine(mirror.queue, mirror.nowPlaying) { queue, now ->
                queue.items.firstOrNull { it.queueItemId == now?.queueItemId } ?: queue.items.firstOrNull()
            }.first { it != null }
        } ?: throw UnsupportedOperationException("nothing to resume")
        only(
            MediaItem.Builder()
                .setMediaId(CarLibrary.RESUME_ID)
                .setMediaMetadata(restored.metadata(library.artAuthority))
                .build(),
        )
    }

    private fun only(item: MediaItem, positionMs: Long = C.TIME_UNSET) = MediaItemsWithStartPosition(listOf(item), 0, positionMs)

    private fun <T : Any> refused(): LibraryResult<T> = LibraryResult.ofError(SessionError.ERROR_PERMISSION_DENIED)

    private fun versions() = mirror.library.value to mirror.history.value

    /** Keep `items`, unless the library has changed since `seen`, when they began to be read. */
    private fun remember(items: List<MediaItem>, seen: Pair<Long, Long>): List<MediaItem> {
        if (versions() != seen) return items
        if (listed.size > REMEMBERED) listed.clear()
        items.associateByTo(listed) { it.mediaId }
        return items
    }

    private fun <T : Any> answer(
        session: MediaSession,
        browser: MediaSession.ControllerInfo,
        block: suspend (KoanEngineInterface) -> LibraryResult<T>,
    ): ListenableFuture<LibraryResult<T>> =
        if (mayBrowse(session, browser)) future { block(mirror.engine()) } else Futures.immediateFuture(refused())

    /** Return a Media3 future and let the browsing client handle failures. */
    private fun <T> future(block: suspend () -> T): ListenableFuture<T> {
        val done = SettableFuture.create<T>()
        val work = scope.launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                done.set(block())
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                done.setException(e)
            }
        }
        // Complete the future even if the service cancels the coroutine.
        work.invokeOnCompletion { cause -> if (cause is CancellationException) done.setException(cause) }
        return done
    }

    private companion object {
        val RESTORED_WITHIN = 5.seconds
        const val REMEMBERED = 5_000
    }
}

/** A car controller outside the system's trusted apps must have a verified package name. */
@OptIn(UnstableApi::class)
internal fun mayBrowse(session: MediaSession, browser: MediaSession.ControllerInfo) =
    browser.isTrusted ||
        browser.isPackageNameVerified && (session.isAutoCompanionController(browser) || session.isAutomotiveController(browser))

/** A browser can request the whole list with a page size of `Int.MAX_VALUE`. */
internal fun <T> List<T>.page(page: Int, size: Int): ImmutableList<T> {
    val from = (page.toLong() * size).coerceAtMost(this.size.toLong()).toInt()
    return ImmutableList.copyOf(subList(from, (from.toLong() + size).coerceAtMost(this.size.toLong()).toInt()))
}
