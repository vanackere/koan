package cc.blit.koan.playback

import android.media.MediaRoute2Info
import android.media.MediaRoute2ProviderService
import android.media.RouteDiscoveryPreference
import android.media.RoutingSessionInfo
import android.os.Build
import android.os.Bundle
import androidx.annotation.RequiresApi
import cc.blit.koan.KoanApp
import cc.blit.koan.ffi.KoanEngine
import cc.blit.koan.ffi.KoanException
import cc.blit.koan.ffi.OutputChoice
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.launch

/**
 * The renderers in Android's output switcher, which the media controls open
 * on the lock screen too. The switcher picks one, sets its volume, and adds
 * and removes Sonos rooms.
 *
 * It reports what the engine's outputs say and turns the system's requests
 * into engine calls, so a change made in the app shows in the switcher as well.
 * `OutputRouter` is the app's side of it. The system binds to it, and runs its
 * callbacks on the main thread.
 */
@RequiresApi(Build.VERSION_CODES.R)
class OutputRouteService : MediaRoute2ProviderService() {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private val mirror get() = (application as KoanApp).mirror
    private val shared get() = (application as KoanApp).routes

    /** The id of the open session. The id stays the same when the music moves to another renderer. */
    private var session: String? = null
    private var sessions = 0

    /** A session request that waits until the music plays on the renderer `output`. */
    private class Opening(val request: Long, val output: String) {
        /** Set when the engine has moved the music. The engine's outputs may show the change later. */
        var moved = false
    }

    private var opening: Opening? = null

    override fun onCreate() {
        super.onCreate()
        scope.launch {
            combine(mirror.outputs, shared.active) { outputs, active -> outputs.takeIf { active } }
                .distinctUntilChanged()
                .collect { publish() }
        }
    }

    override fun onDestroy() {
        scope.cancel()
        shared.busy = false
        super.onDestroy()
    }

    private fun outputs() = mirror.outputs.value.takeIf { shared.active.value }

    private fun publish() {
        val outputs = outputs()
        val to = routed(outputs)
        notifyRoutes(routes(outputs).map { info(it, (it.volume ?: to?.volume).takeIf { _ -> to != null && it.id in to.selected }) })
        val open = session
        val ready = opening?.takeIf { to != null && (it.moved || it.output == to.output) }
        when {
            to != null && ready != null -> {
                val id = "output-${++sessions}"
                session = id
                opening = null
                open?.let(::notifySessionReleased)
                notifySessionCreated(ready.request, info(id, to))
            }
            to != null && open != null -> notifySessionUpdated(info(open, to))
            open != null -> {
                session = null
                notifySessionReleased(open)
            }
        }
        shared.busy = session != null || opening != null
    }

    /** `volume` is the volume of the room, or the volume of the renderer if the room reports none. */
    private fun info(route: Route, volume: Int?) = MediaRoute2Info.Builder(route.id, route.name)
        .setDescription(route.detail)
        .addFeature(FEATURE)
        .setVolumeHandling(if (volume == null) MediaRoute2Info.PLAYBACK_VOLUME_FIXED else MediaRoute2Info.PLAYBACK_VOLUME_VARIABLE)
        .setVolumeMax(MAX_VOLUME)
        .setVolume(volume ?: 0)
        .setExtras(Bundle().apply { putString(OUTPUT, route.output) })
        .apply {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
                setType(MediaRoute2Info.TYPE_REMOTE_SPEAKER)
                setVisibilityRestricted(setOf(packageName))
            }
        }
        .build()

    private fun info(id: String, to: Routed) = RoutingSessionInfo.Builder(id, packageName)
        .setName(to.name)
        .setVolumeHandling(if (to.volume == null) MediaRoute2Info.PLAYBACK_VOLUME_FIXED else MediaRoute2Info.PLAYBACK_VOLUME_VARIABLE)
        .setVolumeMax(MAX_VOLUME)
        .setVolume(to.volume ?: 0)
        .apply {
            to.selected.forEach(::addSelectedRoute)
            to.selectable.forEach(::addSelectableRoute)
            to.deselectable.forEach(::addDeselectableRoute)
        }
        .build()

    private fun route(id: String) = routes(outputs()).firstOrNull { it.id == id }

    override fun onCreateSession(requestId: Long, packageName: String, routeId: String, sessionHints: Bundle?) {
        val route = route(routeId)
        if (packageName != this.packageName || route == null) return notifyRequestFailed(requestId, REASON_ROUTE_NOT_AVAILABLE)
        // Handle one request at a time. A new request replaces the one in
        // progress.
        opening?.let { notifyRequestFailed(it.request, REASON_REJECTED) }
        val request = Opening(requestId, route.output)
        opening = request
        shared.busy = true
        if (routed(outputs())?.output == route.output) return publish()
        ask(failed = {
            if (opening === request) {
                opening = null
                notifyRequestFailed(requestId, REASON_NETWORK_ERROR)
                publish()
            }
        }) {
            selectOutput(OutputChoice.Renderer(route.output))
            request.moved = true
            publish()
        }
    }

    /** The listener chose the phone in the switcher. Ignore the call if another session has already replaced this one. */
    override fun onReleaseSession(requestId: Long, sessionId: String) {
        if (sessionId == session) ask { selectOutput(OutputChoice.Default) }
    }

    override fun onSelectRoute(requestId: Long, sessionId: String, routeId: String) = group(requestId, sessionId, routeId, join = true)

    override fun onDeselectRoute(requestId: Long, sessionId: String, routeId: String) = group(requestId, sessionId, routeId, join = false)

    private fun group(requestId: Long, sessionId: String, routeId: String, join: Boolean) {
        val room = route(routeId)?.room
        val to = routed(outputs())?.output
        if (sessionId != session || room == null || to == null) return notifyRequestFailed(requestId, REASON_ROUTE_NOT_AVAILABLE)
        ask(failed = {
            notifyRequestFailed(requestId, REASON_NETWORK_ERROR)
            // The switcher shows the requested change until the service
            // publishes the real state.
            publish()
        }) {
            groupRoom(to, room, join)
        }
    }

    /** Always refused: no session offers a route to transfer to. The system opens another session instead. */
    override fun onTransferToRoute(requestId: Long, sessionId: String, routeId: String) =
        notifyRequestFailed(requestId, REASON_INVALID_COMMAND)

    override fun onSetSessionVolume(requestId: Long, sessionId: String, volume: Int) {
        if (sessionId == session) ask { setOutputVolume(volume.coerceIn(0, MAX_VOLUME).toUByte()) }
    }

    /** The switcher has a slider for each room of a group. */
    override fun onSetRouteVolume(requestId: Long, routeId: String, volume: Int) {
        val route = route(routeId)
        if (route == null || routed(outputs())?.selected?.contains(routeId) != true) return notifyRequestFailed(requestId, REASON_ROUTE_NOT_AVAILABLE)
        val to = volume.coerceIn(0, MAX_VOLUME).toUByte()
        ask {
            if (route.room != null && route.volume != null) setRoomVolume(route.output, route.room, to) else setOutputVolume(to)
        }
    }

    /** The switcher is open: look for speakers. */
    override fun onDiscoveryPreferenceChanged(preference: RouteDiscoveryPreference) {
        if (preference.shouldPerformActiveScan()) ask { searchRenderers() }
    }

    private fun ask(failed: () -> Unit = {}, block: suspend KoanEngine.() -> Unit) {
        scope.launch {
            try {
                mirror.engine().block()
            } catch (e: KoanException) {
                failed()
                mirror.report(e)
            }
        }
    }

    companion object {
        /** A route feature that only kōan uses, so that kōan does not list the routes of other apps. */
        const val FEATURE = "cc.blit.koan.OUTPUT"

        /** The renderer a route plays to, in the route's extras. */
        const val OUTPUT = "output"

        private const val MAX_VOLUME = 100
    }
}
