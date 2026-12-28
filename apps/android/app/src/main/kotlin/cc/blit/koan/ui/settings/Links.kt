package cc.blit.koan.ui.settings

import android.app.SearchManager
import android.content.Intent
import android.provider.MediaStore
import androidx.activity.ComponentActivity
import androidx.activity.compose.LocalActivity
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.core.util.Consumer
import cc.blit.koan.KoanApp
import cc.blit.koan.playback.CarLibrary
import kotlinx.coroutines.launch

/**
 * The manifest's intent filters determine what the app receives at launch
 * and while open. The account handles invite and pairing links
 * (`koan.rocks/join/`, `koan.rocks/pair/`, `koan://join`) and invites
 * shared as text. EQ files and other shared text use the same import as
 * the file picker in Settings. The engine handles assistant playback requests.
 */
@Composable
fun OpenedLinks(account: AccountModel, dsp: DspModel) {
    val activity = LocalActivity.current as ComponentActivity
    val scope = rememberCoroutineScope()
    val take: (Intent) -> Unit = { intent ->
        val files = sharedFiles(intent)
        val text = intent.getStringExtra(Intent.EXTRA_TEXT).takeIf { intent.action == Intent.ACTION_SEND }
        when {
            files.isNotEmpty() -> scope.launch { dsp.importPaths(copyIn(activity, files)) }
            text != null -> scope.launch { account.parseInvite(text)?.let(account::offer) ?: dsp.importText(text) }
            intent.action == MediaStore.INTENT_ACTION_MEDIA_PLAY_FROM_SEARCH -> {
                val asked = CarLibrary.spoken(intent.getStringExtra(SearchManager.QUERY), intent.extras)
                (activity.application as KoanApp).mirror.launch { playSpoken(asked) }
            }
            intent.action == Intent.ACTION_VIEW -> intent.data?.let(account::open)
        }
    }
    // The intent the activity was started with, once: not again when it is
    // recreated holding the same intent.
    var launchHandled by rememberSaveable { mutableStateOf(false) }
    LaunchedEffect(activity) {
        if (!launchHandled) {
            launchHandled = true
            activity.intent?.let(take)
        }
    }
    DisposableEffect(activity) {
        val listener = Consumer<Intent> { take(it) }
        activity.addOnNewIntentListener(listener)
        onDispose { activity.removeOnNewIntentListener(listener) }
    }
}
