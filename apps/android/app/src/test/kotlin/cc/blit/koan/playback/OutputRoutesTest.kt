package cc.blit.koan.playback

import cc.blit.koan.ffi.OutputChoice
import cc.blit.koan.ffi.OutputInfo
import cc.blit.koan.ffi.OutputRoom
import cc.blit.koan.ffi.OutputsInfo
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class OutputRoutesTest {
    private val amp = OutputInfo("uuid:amp", "Amp", "upnp", "Evo", false, null, false)
    private val kitchen = OutputInfo("uuid:k", "Kitchen", "upnp", "Sonos One", false, null, false, listOf(OutputRoom("K", "Kitchen")))
    private val upstairs = OutputInfo("uuid:s", "Study + Bath", "upnp", "Sonos One", true, null, false, listOf(OutputRoom("S", "Study"), OutputRoom("B", "Bath")))

    private fun playing(current: OutputChoice, owner: String? = null) =
        OutputsInfo(owner, emptyList(), listOf(amp, kitchen, upstairs), current, 30u, emptyList(), false)

    @Test fun eachSonosRoomIsARoute() {
        val routes = routes(playing(OutputChoice.Default))
        assertEquals(listOf("uuid:amp", "room:K", "room:S", "room:B"), routes.map { it.id })
        assertEquals("a room plays with its group", "uuid:s", routes.last().output)
        assertEquals("In use by something else", routes.last().detail)
        assertNull(routed(playing(OutputChoice.Default)))
    }

    @Test fun aRoomHasItsOwnVolume() {
        val loud = upstairs.copy(rooms = listOf(OutputRoom("S", "Study", 40u), OutputRoom("B", "Bath")))
        val outputs = OutputsInfo(null, emptyList(), listOf(amp, loud), OutputChoice.Renderer("uuid:s"), 30u, emptyList(), false)
        assertEquals(listOf(null, 40, null), routes(outputs).map { it.volume })
        assertEquals("the group's", 30, routed(outputs)!!.volume)
    }

    @Test fun onlySonosRoomsAreGrouped() {
        val group = routed(playing(OutputChoice.Renderer("uuid:s")))!!
        assertEquals(listOf("room:S", "room:B"), group.selected)
        assertEquals(listOf("room:K"), group.selectable)
        assertEquals(group.selected, group.deselectable)
        assertEquals("the last room has no group to leave", emptyList<String>(), routed(playing(OutputChoice.Renderer("uuid:k")))!!.deselectable)
        val alone = routed(playing(OutputChoice.Renderer("uuid:amp")))!!
        assertEquals(listOf("uuid:amp"), alone.selected)
        assertEquals(emptyList<String>(), alone.selectable + alone.deselectable)
    }

    /** The switcher shows only where the music of this phone plays. */
    @Test fun aControlledDeviceHasNoRoutes() {
        val there = playing(OutputChoice.Renderer("uuid:k"), owner = "Desk")
        assertEquals(emptyList<Route>(), routes(there))
        assertNull(routed(there))
    }
}
