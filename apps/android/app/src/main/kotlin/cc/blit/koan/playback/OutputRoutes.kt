package cc.blit.koan.playback

import cc.blit.koan.ffi.OutputChoice
import cc.blit.koan.ffi.OutputsInfo
import kotlinx.coroutines.flow.MutableStateFlow

/**
 * State shared by the output switcher service, `OutputRouter` and `KoanPlayer`,
 * which all run in this process. Use it only on the main thread.
 */
class OutputRoutes {
    /** Whether the playback service is up, so that the switcher has a player to show. */
    val active = MutableStateFlow(false)

    /** A routing session is open or being opened. */
    var busy = false

    /** The id that the system gives to the routing session. The media session uses it to refer to the routing session. */
    val controller = MutableStateFlow<String?>(null)
}

/** A speaker in the output switcher: a Sonos room, or a renderer of another brand. */
internal data class Route(
    val id: String,
    val name: String,
    val detail: String,
    /** The renderer to play to. For a Sonos room, this is the renderer of its group. */
    val output: String,
    /** The Sonos room to add or remove. */
    val room: String? = null,
    /** The volume of this room. Set only for a room of the active group. */
    val volume: Int? = null,
)

/** The renderer this phone plays to, and which routes are part of it. */
internal data class Routed(
    val name: String,
    val output: String,
    val volume: Int?,
    val selected: List<String>,
    /** Rooms that can join. */
    val selectable: List<String>,
    /** Rooms that can leave. */
    val deselectable: List<String>,
)

/**
 * The renderers of this phone as routes. Each Sonos room has its own route,
 * because the switcher groups routes. The list is empty while the phone
 * controls another device, because the switcher shows only where the music of
 * this phone plays.
 */
internal fun routes(outputs: OutputsInfo?): List<Route> =
    outputs?.takeIf { it.owner == null }?.renderers.orEmpty().flatMap { of ->
        val taken = "In use by something else".takeIf { of.busy }
        if (of.rooms.isEmpty()) {
            listOf(Route(of.id, of.name, taken ?: of.detail, of.id))
        } else {
            val grouped = "Grouped as ${of.name}".takeIf { of.rooms.size > 1 }
            of.rooms.map { Route("room:${it.id}", it.name, taken ?: grouped ?: of.detail, of.id, it.id, it.volume?.toInt()) }
        }
    }

/** The routing session for the current renderer. Null when the music plays on the phone itself. */
internal fun routed(outputs: OutputsInfo?): Routed? {
    val udn = (outputs?.current as? OutputChoice.Renderer)?.udn ?: return null
    val all = routes(outputs)
    val here = all.filter { it.output == udn }.ifEmpty { return null }
    val rooms = here.all { it.room != null }
    return Routed(
        name = outputs.renderers.first { it.id == udn }.name,
        output = udn,
        volume = outputs.volume?.toInt(),
        selected = here.map { it.id },
        selectable = if (rooms) all.filter { it.output != udn && it.room != null }.map { it.id } else emptyList(),
        // The only room of a group cannot leave it.
        deselectable = if (rooms && here.size > 1) here.map { it.id } else emptyList(),
    )
}
