package cc.blit.koan.playback

import android.app.Application
import android.os.Bundle
import android.os.Looper
import androidx.media3.common.Player
import androidx.media3.common.SimpleBasePlayer
import androidx.media3.session.MediaSession
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(application = Application::class, sdk = [35])
class LibraryCallbackTest {
    private val silent = object : SimpleBasePlayer(Looper.getMainLooper()) {
        override fun getState(): State = State.Builder().setAvailableCommands(Player.Commands.EMPTY).build()
    }

    private fun app(name: String, trusted: Boolean = false, verified: Boolean = true) =
        MediaSession.ControllerInfo.createTestOnlyControllerInfo(name, 1, 10_123, 1, 1, trusted, Bundle(), verified)

    @Test
    fun theLibraryIsForTheSystemAndTheCar() {
        val session = MediaSession.Builder(RuntimeEnvironment.getApplication(), silent).build()
        val car = "com.google.android.projection.gearhead"
        assertTrue(mayBrowse(session, app(car)))
        assertTrue(mayBrowse(session, app("com.android.systemui", trusted = true)))
        assertFalse(mayBrowse(session, app("com.example.nosy")))
        assertFalse("a name nobody vouches for", mayBrowse(session, app(car, verified = false)))
        session.release()
    }

    @Test
    fun aPageIsCutFromTheList() {
        val all = List(5) { it }
        assertEquals(all, all.page(0, Int.MAX_VALUE))
        assertEquals(listOf(2, 3), all.page(1, 2))
        assertEquals(emptyList<Int>(), all.page(3, Int.MAX_VALUE))
    }
}
