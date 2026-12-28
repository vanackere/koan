package cc.blit.koan.net

import android.app.Application
import android.content.ContentProvider
import android.content.ContentValues
import android.database.Cursor
import android.database.MatrixCursor
import android.net.Uri
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

/** AndroidX connection types are disconnected (0), native Android Automotive OS (1) and phone projection (2). */
class FakeCarConnection : ContentProvider() {
    override fun onCreate() = true

    override fun query(uri: Uri, columns: Array<String>?, where: String?, args: Array<String>?, order: String?): Cursor =
        MatrixCursor(columns!!).apply { state?.let { addRow(arrayOf(it)) } }

    override fun getType(uri: Uri): String? = null
    override fun insert(uri: Uri, values: ContentValues?): Uri? = null
    override fun delete(uri: Uri, where: String?, args: Array<String>?) = 0
    override fun update(uri: Uri, values: ContentValues?, where: String?, args: Array<String>?) = 0

    companion object {
        var state: Int? = null
    }
}

@RunWith(RobolectricTestRunner::class)
@Config(application = Application::class, sdk = [35])
class NetworkWatchTest {
    @Test
    fun aCarIsWhatAndroidAutoSaysItIs() {
        Robolectric.buildContentProvider(FakeCarConnection::class.java).create("androidx.car.app.connection")
        for ((state, driving) in listOf(null to false, 0 to false, 1 to true, 2 to true)) {
            FakeCarConnection.state = state
            assertEquals("state $state", driving, connectedToCar(RuntimeEnvironment.getApplication()))
        }
    }

    @Test
    fun aPhoneWithoutAndroidAutoIsInNoCar() = assertFalse(connectedToCar(RuntimeEnvironment.getApplication()))
}
