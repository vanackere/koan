package cc.blit.koan.playback

import androidx.media3.common.Player
import cc.blit.koan.ffi.OutputChoice
import cc.blit.koan.ffi.OutputsInfo
import cc.blit.koan.ffi.RepeatMode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class KoanPlayerTest {
    @Test
    fun repeatRoundTrips() {
        for (mode in RepeatMode.entries) assertEquals(mode, koanRepeat(mediaRepeat(mode)))
        assertEquals(Player.REPEAT_MODE_ALL, mediaRepeat(RepeatMode.QUEUE))
    }

    /** The volume keys change the phone's volume unless the output is a renderer that reports a volume. */
    @Test
    fun onlyARendererGivesTheKeysItsVolume() {
        val amp = OutputsInfo(null, emptyList(), emptyList(), OutputChoice.Renderer("uuid:amp"), 40u, emptyList(), false)
        assertEquals(40, rendererVolume(amp))
        assertNull(rendererVolume(amp.copy(volume = null)))
        assertNull(rendererVolume(amp.copy(current = OutputChoice.Default)))
        assertNull(rendererVolume(null))
    }
}
