package cc.blit.koan.ui.settings

import cc.blit.koan.ffi.KoanException
import cc.blit.koan.ffi.OutputChoice
import cc.blit.koan.ffi.OutputInfo
import cc.blit.koan.ffi.OutputRoom
import cc.blit.koan.ffi.OutputsInfo
import cc.blit.koan.ffi.RendererOutput
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

/** The Output half of Play on: searching for renderers, picking one, and what each state says. */
@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
@Config(application = android.app.Application::class, sdk = [35])
class OutputPickerTest {
    private val fake = FakeEngine()
    private val amp = OutputInfo("uuid:amp", "Living room amp", "upnp", "WiiM Pro", false, null, false)
    private val tv = OutputInfo("uuid:tv", "Television", "upnp", "", true, null, false)
    private val phone = OutputInfo("Speaker", "Speaker", "builtin", "", false, null, false)

    private fun outputs(current: OutputChoice, vararg renderers: OutputInfo) =
        OutputsInfo(null, listOf(phone), renderers.toList(), current, null, emptyList(), false)

    @Test fun openingTheSheetSearchesOnceAndSaysSoUntilTheAnswersAreIn() = runTest {
        val picker = OutputPicker({ fake.engine }, backgroundScope)
        backgroundScope.launch { picker.search() }
        runCurrent()
        assertEquals(1, fake.called("searchRenderers").size)
        assertTrue(picker.state.value.searching)
        assertEquals("Looking for speakers and streamers on this network…", noRenderers(searching = true))

        advanceTimeBy(OutputPicker.SEARCH_MS + 1)
        assertFalse(picker.state.value.searching)
        advanceTimeBy(60_000)
        assertEquals("no timer: the list follows announcements", 1, fake.called("searchRenderers").size)

        backgroundScope.launch { picker.search() }
        runCurrent()
        assertEquals("Search again searches", 2, fake.called("searchRenderers").size)
    }

    @Test fun pickingARendererConnectsThenPlaysThere() = runTest {
        val gate = CompletableDeferred<Unit>()
        fake.answers["selectOutput"] = { Unit }
        val picker = OutputPicker({ gate.await(); fake.engine }, this)
        picker.choose(amp)
        assertEquals(OutputState.Connecting("uuid:amp", "Living room amp"), outputState(outputs(OutputChoice.Default, amp), null, picker.state.value.connecting, picker.state.value.failed))
        assertEquals("Connecting…", rendererDetail(amp, OutputState.Connecting(amp.id, amp.name)))
        gate.complete(Unit)
        advanceUntilIdle()
        assertEquals(listOf(listOf<Any?>(OutputChoice.Renderer("uuid:amp"))), fake.called("selectOutput"))
        assertNull(picker.state.value.connecting)
        val playing = outputState(outputs(OutputChoice.Renderer("uuid:amp"), amp), RendererOutput("uuid:amp", "Living room amp", null, null), null, null)
        assertEquals(OutputState.Playing("uuid:amp", "Living room amp", null), playing)
        assertEquals("Playing here · WiiM Pro · UPnP", rendererDetail(amp, playing))
    }

    @Test fun aRendererThatRefusesSaysWhyAndTheMusicStaysPut() = runTest {
        fake.answers["selectOutput"] = { throw KoanException.Audio("no answer from uuid:amp") }
        val picker = OutputPicker({ fake.engine }, this)
        picker.choose(amp)
        advanceUntilIdle()
        val failed = outputState(outputs(OutputChoice.Default, amp), null, picker.state.value.connecting, picker.state.value.failed)
        assertEquals(OutputState.Failed("uuid:amp", "Living room amp", "no answer from uuid:amp"), failed)
        assertEquals("Couldn't play here: no answer from uuid:amp", rendererDetail(amp, failed))
        // Still here: nothing was switched.
        assertNull(playingTo(outputs(OutputChoice.Default, amp), null))
    }

    @Test fun thisPhoneIsTheWayBack() = runTest {
        fake.answers["selectOutput"] = { Unit }
        val picker = OutputPicker({ fake.engine }, this)
        picker.choose(null)
        advanceUntilIdle()
        assertEquals(listOf(listOf<Any?>(OutputChoice.Default)), fake.called("selectOutput"))
        assertEquals(OutputState.Here, outputState(outputs(OutputChoice.Default, amp), null, null, null))
    }

    @Test fun aControlledDevicesOutputIsPickedThereAndRefusalsShown() = runTest {
        fake.answers["selectOutput"] = { Unit }
        val picker = OutputPicker({ fake.engine }, this)
        picker.chooseThere(OutputChoice.Device("Scarlett 4i4 USB"))
        advanceUntilIdle()
        assertEquals(listOf(listOf<Any?>(OutputChoice.Device("Scarlett 4i4 USB"))), fake.called("selectOutput"))
        assertNull(picker.state.value.refused)

        fake.answers["selectOutput"] = { throw KoanException.Remote("Studio Mac is out of reach.") }
        picker.chooseThere(OutputChoice.Default)
        advanceUntilIdle()
        assertEquals("Studio Mac is out of reach.", picker.state.value.refused)
    }

    @Test fun anOutputSaysWhichPresetItIsSetTo() {
        val mac = OutputsInfo("Studio Mac", emptyList(), emptyList(), OutputChoice.Default, null, listOf("Harman", "Flat"), true)
        val scarlett = OutputInfo("Scarlett 4i4 USB", "Scarlett 4i4 USB", "usb", "", false, "Harman", false)
        assertEquals("Harman", presetSummary(scarlett, mac))
        assertEquals("Harman, edited", presetSummary(scarlett.copy(unsaved = true), mac))
        assertEquals("Flat", presetSummary(scarlett.copy(preset = null), mac))
        assertEquals("Unsaved", presetSummary(scarlett.copy(preset = null, unsaved = true), mac))
        assertNull("no presets, nothing to say", presetSummary(phone, outputs(OutputChoice.Default)))
    }

    @Test fun theOutputButtonNamesOnlySomewhereParticular() {
        val speaker = OutputInfo(PHONE_SPEAKER, PHONE_SPEAKER, "", "", false, null, false)
        val own = OutputsInfo(null, listOf(speaker), emptyList(), OutputChoice.Default, null, emptyList(), false)
        assertNull("the phone's speaker is the default: the glyph alone", outputLabel(own))
        assertFalse("its route is the system's: nothing to choose", canChooseOutput(own, controlling = false))
        val qudelix = own.copy(devices = listOf(OutputInfo("Qudelix-5K", "Qudelix-5K", "", "", false, null, false)))
        assertEquals("Qudelix-5K", outputLabel(qudelix))
        val toAmp = own.copy(renderers = listOf(amp), current = OutputChoice.Renderer(amp.id))
        assertEquals("Living room amp", outputLabel(toAmp))
        assertTrue(canChooseOutput(own.copy(renderers = listOf(amp)), controlling = false))

        val mac = OutputsInfo("Studio Mac", emptyList(), emptyList(), OutputChoice.Default, null, emptyList(), false)
        assertNull("another device's System Default is not named", outputLabel(mac))
        assertEquals("Scarlett 4i4 USB", outputLabel(mac.copy(current = OutputChoice.Device("Scarlett 4i4 USB"))))
        assertTrue(canChooseOutput(mac, controlling = true))
        assertFalse("not yet published", canChooseOutput(own, controlling = true))
    }

    private val kitchen = OutputInfo("uuid:k", "Kitchen", "upnp", "Sonos One", false, null, false, listOf(OutputRoom("K", "Kitchen")))
    private val upstairs = OutputInfo("uuid:b", "Study + Bath", "upnp", "Sonos One", false, null, false, listOf(OutputRoom("S", "Study"), OutputRoom("B", "Bath")))

    @Test fun roomsAreOfferedWhileASonosGroupPlays() {
        assertEquals(emptyList<RoomChoice>(), roomChoices(outputs(OutputChoice.Default, kitchen, upstairs)))
        assertEquals("not a Sonos group", emptyList<RoomChoice>(), roomChoices(outputs(OutputChoice.Renderer("uuid:amp"), amp, kitchen)))

        val rooms = roomChoices(outputs(OutputChoice.Renderer("uuid:k"), amp, kitchen, upstairs))
        assertEquals(listOf("Bath", "Kitchen", "Study"), rooms.map { it.name })
        assertEquals(listOf("Grouped as Study + Bath", "Playing here", "Grouped as Study + Bath"), rooms.map { it.detail })
        assertEquals("the last room has no group to leave", listOf(false, true, false), rooms.map { it.fixed })

        val taken = roomChoices(outputs(OutputChoice.Renderer("uuid:b"), kitchen.copy(busy = true), upstairs)).first { it.name == "Kitchen" }
        assertTrue(taken.busy)
        assertEquals("In use by something else. Adding it takes over.", taken.detail)
    }

    @Test fun eachRoomOfAGroupHasItsVolume() = runTest {
        val loud = upstairs.copy(rooms = listOf(OutputRoom("S", "Study", 40u), OutputRoom("B", "Bath", 15u)))
        val rooms = roomChoices(outputs(OutputChoice.Renderer("uuid:b"), kitchen, loud))
        assertEquals(listOf(15, null, 40), rooms.map { it.volume })
        val alone = kitchen.copy(rooms = listOf(OutputRoom("K", "Kitchen", 20u)))
        assertNull("the group's volume is its own", roomChoices(outputs(OutputChoice.Renderer("uuid:k"), alone)).single().volume)

        val picker = OutputPicker({ fake.engine }, this)
        picker.setRoomVolume("uuid:b", "B", 130)
        advanceUntilIdle()
        assertEquals(listOf<Any?>("uuid:b", "B"), fake.called("setRoomVolume").single().take(2))
    }

    /** The room stays marked as moving until the outputs show its new place. Otherwise, its row would briefly show the old state. */
    @Test fun aRoomIsMovingUntilTheOutputsShowIt() = runTest {
        val shown = CompletableDeferred<Unit>()
        val picker = OutputPicker({ fake.engine }, this)
        val before = outputs(OutputChoice.Renderer("uuid:k"), kitchen, upstairs)
        picker.groupRoom("uuid:k", roomChoices(before).first { it.id == "B" }) { shown.await() }
        advanceUntilIdle()
        assertEquals("B", picker.state.value.regrouping)
        shown.complete(Unit)
        advanceUntilIdle()
        assertNull(picker.state.value.regrouping)

        assertFalse(placed(before, "B", here = true))
        assertTrue(placed(before, "K", here = true))
        assertTrue(placed(before, "B", here = false))
    }

    @Test fun aRoomJoinsOrLeavesOneAtATimeAndARefusalIsShown() = runTest {
        val gate = CompletableDeferred<Unit>()
        val picker = OutputPicker({ gate.await(); fake.engine }, this)
        val (bath, _, study) = roomChoices(outputs(OutputChoice.Renderer("uuid:k"), kitchen, upstairs))
        picker.groupRoom("uuid:k", bath)
        picker.groupRoom("uuid:k", study)
        assertEquals("B", picker.state.value.regrouping)
        gate.complete(Unit)
        advanceUntilIdle()
        assertEquals(listOf(listOf<Any?>("uuid:k", "B", true)), fake.called("groupRoom"))
        assertNull(picker.state.value.regrouping)

        fake.answers["groupRoom"] = { throw KoanException.Remote("Bath is not answering.") }
        picker.groupRoom("uuid:k", bath.copy(here = true))
        advanceUntilIdle()
        assertEquals(listOf<Any?>("uuid:k", "B", false), fake.called("groupRoom").last())
        assertEquals("Bath is not answering.", picker.state.value.roomRefused)
        assertNull(picker.state.value.regrouping)
    }

    @Test fun eachRendererSaysWhatItIs() {
        val here = OutputState.Here
        assertEquals("WiiM Pro · UPnP", rendererDetail(amp, here))
        assertEquals("In use by something else. Picking it takes over.", rendererDetail(tv, here))
        val skipped = OutputState.Playing("uuid:amp", "Living room amp", "The amp could not play FLAC at 192 kHz")
        assertEquals("The amp could not play FLAC at 192 kHz", rendererDetail(amp, skipped))
        assertEquals("No UPnP speakers or streamers found on this network. Turn one on, and it appears here.", noRenderers(false))
        assertEquals("Allow nearby devices in Settings to find kōan devices on this network.", LOCAL_NETWORK_BLOCKED)
    }
}
