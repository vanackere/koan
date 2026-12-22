package cc.blit.koan.playback

import android.content.Context
import android.media.MediaRoute2Info
import android.media.MediaRouter2
import android.media.RouteDiscoveryPreference
import android.os.Build
import androidx.annotation.RequiresApi
import androidx.core.content.ContextCompat
import cc.blit.koan.engine.EngineMirror
import cc.blit.koan.ffi.OutputChoice
import cc.blit.koan.ffi.OutputsInfo
import java.util.concurrent.Executor
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.launch

/**
 * The app's side of the output switcher: it asks the system for the routes
 * `OutputRouteService` publishes, and opens a routing session when a renderer
 * is picked in the app, so that the switcher shows it and can change it.
 *
 * Up as long as the playback service is, since the switcher is opened from
 * its media controls.
 */
@RequiresApi(Build.VERSION_CODES.R)
class OutputRouter(context: Context, private val engine: EngineMirror, private val shared: OutputRoutes, scope: CoroutineScope) {
    private val router = MediaRouter2.getInstance(context)
    private val routes = MutableStateFlow(emptyList<MediaRoute2Info>())
    private var closed = false

    private val found = object : MediaRouter2.RouteCallback() {
        override fun onRoutesAdded(added: List<MediaRoute2Info>) = list()
        override fun onRoutesChanged(changed: List<MediaRoute2Info>) = list()
        override fun onRoutesRemoved(removed: List<MediaRoute2Info>) = list()
    }

    private val transfers = object : MediaRouter2.TransferCallback() {
        override fun onTransfer(old: MediaRouter2.RoutingController, new: MediaRouter2.RoutingController) {
            shared.controller.value = new.id.takeIf { new != router.systemController }
            // Without this call, the system releases the old session only after
            // 30 seconds.
            if (old != router.systemController) old.release()
        }

        override fun onStop(controller: MediaRouter2.RoutingController) {
            if (shared.controller.value == controller.id) shared.controller.value = null
        }
    }

    init {
        val main = ContextCompat.getMainExecutor(context)
        router.registerTransferCallback(main, transfers)
        listen(main, scan = false)
        shared.active.value = true
        list()
        // The system binds the service and lists its routes only during an
        // active scan or while a session is open. The switcher starts a scan
        // when it opens. When the listener picks a renderer in the app, kōan
        // must start a scan to open the session.
        scope.launch {
            combine(engine.outputs, shared.controller) { outputs, controller -> playing(outputs).takeIf { controller == null } }
                .distinctUntilChanged()
                .collectLatest { udn ->
                    if (udn == null) return@collectLatest
                    listen(main, scan = true)
                    try {
                        delay(SCAN_MS)
                    } finally {
                        listen(main, scan = false)
                    }
                }
        }
        scope.launch {
            combine(engine.outputs, routes) { outputs, routes ->
                val udn = playing(outputs)
                udn to routes.firstOrNull { it.extras?.getString(OutputRouteService.OUTPUT) == udn }
            }
                // React when another renderer is picked or when its route
                // appears, but not when a volume or a room changes.
                .distinctUntilChanged { old, new -> old.first == new.first && old.second?.id == new.second?.id }
                .collect { (udn, route) -> if (udn != null && route != null && !shared.busy) router.transferTo(route) }
        }
    }

    /** Request the routes of kōan. A new request replaces the previous one. */
    private fun listen(main: Executor, scan: Boolean) {
        if (closed) return
        router.registerRouteCallback(main, found, RouteDiscoveryPreference.Builder(listOf(OutputRouteService.FEATURE), scan).build())
    }

    /** The renderer this phone plays to. */
    private fun playing(outputs: OutputsInfo?) = (outputs?.takeIf { it.owner == null }?.current as? OutputChoice.Renderer)?.udn

    private fun list() {
        routes.value = router.routes
    }

    private companion object {
        /** How long to scan before giving up, if the service or the renderer does not respond. */
        const val SCAN_MS = 10_000L
    }

    fun close() {
        closed = true
        shared.active.value = false
        shared.controller.value = null
        router.unregisterRouteCallback(found)
        router.unregisterTransferCallback(transfers)
    }
}
