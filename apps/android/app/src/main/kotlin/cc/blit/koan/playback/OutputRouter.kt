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
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.MutableStateFlow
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
        router.registerRouteCallback(main, found, RouteDiscoveryPreference.Builder(listOf(OutputRouteService.FEATURE), false).build())
        shared.active.value = true
        list()
        scope.launch {
            combine(engine.outputs, routes) { outputs, routes ->
                val udn = (outputs?.takeIf { it.owner == null }?.current as? OutputChoice.Renderer)?.udn
                udn to routes.firstOrNull { it.extras?.getString(OutputRouteService.OUTPUT) == udn }
            }
                // React when another renderer is picked or when its route
                // appears, but not when a volume or a room changes.
                .distinctUntilChanged { old, new -> old.first == new.first && old.second?.id == new.second?.id }
                .collect { (udn, route) -> if (udn != null && route != null && !shared.busy) router.transferTo(route) }
        }
    }

    private fun list() {
        routes.value = router.routes
    }

    fun close() {
        shared.active.value = false
        shared.controller.value = null
        router.unregisterRouteCallback(found)
        router.unregisterTransferCallback(transfers)
    }
}
