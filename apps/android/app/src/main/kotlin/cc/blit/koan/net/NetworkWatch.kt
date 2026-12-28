package cc.blit.koan.net

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.PowerManager
import android.util.Log
import androidx.core.content.ContextCompat
import cc.blit.koan.engine.EngineMirror
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

/**
 * Tells the engine when the device's default network changes: Wi-Fi to mobile
 * data and back, or none at all. Connections to the server made on the last
 * network are no use on the next, so the engine makes them afresh and tries a
 * server it had given up on at once rather than when its backoff says.
 *
 * While the phone is connected to Android Auto, every network counts as
 * metered. The car's Wi-Fi uses mobile data, and the phone may soon lose
 * its connection to home Wi-Fi.
 */
class NetworkWatch(private val context: Context, private val mirror: EngineMirror) {
    private val lock = Any()
    private val telling = Any()
    private val connectivity = context.getSystemService(ConnectivityManager::class.java)
    /** The network the app started on: answered again at registration, which is no change. */
    private var current: Network? = connectivity.activeNetwork
    private val power = context.getSystemService(PowerManager::class.java)
    @Volatile private var metered = connectivity.isActiveNetworkMetered
    /** Whether Android Auto reports a car connection. Null until the first query finishes. */
    @Volatile private var driving: Boolean? = null
    private var told: Boolean? = null
    private var toldMetered: Boolean? = null

    init {
        connectivity.registerDefaultNetworkCallback(
            object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) = moved(network)
                override fun onCapabilitiesChanged(network: Network, caps: NetworkCapabilities) {
                    metered = !caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_METERED)
                    tellConstrained()
                }
                override fun onLost(network: Network) {
                    synchronized(lock) { if (current != network) return }
                    moved(null)
                }
            },
        )
        ContextCompat.registerReceiver(
            context,
            object : BroadcastReceiver() {
                override fun onReceive(context: Context, intent: Intent) = tellConstrained()
            },
            IntentFilter(PowerManager.ACTION_POWER_SAVE_MODE_CHANGED),
            ContextCompat.RECEIVER_NOT_EXPORTED,
        )
        // Android Auto sends this broadcast from another app. Any app can
        // trigger a query, but only the provider supplies the connection state.
        ContextCompat.registerReceiver(
            context,
            object : BroadcastReceiver() {
                override fun onReceive(context: Context, intent: Intent) = askCar()
            },
            IntentFilter(CAR_CONNECTION_UPDATED),
            ContextCompat.RECEIVER_EXPORTED,
        )
        tellConstrained()
        askCar()
    }

    /** Query off the main thread because Android Auto may need to start first. */
    private fun askCar() {
        cars.execute {
            driving = connectedToCar(context)
            tellConstrained()
        }
    }

    /**
     * Report what the network allows. Background work nobody asked for, such as
     * fetching covers ahead, waits on a metered network or while the device
     * saves power. Streaming quality ignores power saving, which does not
     * change what data costs.
     *
     * The state is read and reported under one lock, so a slower report never
     * overwrites a newer one.
     */
    private fun tellConstrained() = mirror.launch {
        synchronized(telling) {
            val driving = driving
            val metered = metered || driving != false
            val constrained = metered || power.isPowerSaveMode
            if (told != constrained) {
                setNetworkConstrained(constrained)
                told = constrained
            }
            // The player assumes the network is metered until the first report.
            // Wait for the car query before reporting an unmetered network.
            if (toldMetered != metered && (driving != null || this@NetworkWatch.metered)) {
                setNetworkMetered(metered)
                toldMetered = metered
            }
        }
    }

    private fun moved(network: Network?) {
        val changed = synchronized(lock) {
            val changed = current != network
            current = network
            changed
        }
        if (changed) mirror.launch { networkChanged() }
    }

    private companion object {
        const val CAR_CONNECTION_UPDATED = "androidx.car.app.connection.action.CAR_CONNECTION_UPDATED"

        /** Run queries in order so an older result cannot overwrite a newer one. */
        val cars: ExecutorService = Executors.newSingleThreadExecutor { Thread(it, "koan-car-connection") }
    }
}

private const val CAR_CONNECTION_STATE = "CarConnectionState"
private val CAR_CONNECTION: Uri = Uri.parse("content://androidx.car.app.connection")

/**
 * Uses the same provider and column as `androidx.car.app.connection.CarConnection`
 * on phones. Any nonzero state indicates a car connection. Returns false
 * if Android Auto is absent or the query fails.
 */
internal fun connectedToCar(context: Context): Boolean = try {
    context.contentResolver.query(CAR_CONNECTION, arrayOf(CAR_CONNECTION_STATE), null, null, null)?.use {
        val state = it.getColumnIndex(CAR_CONNECTION_STATE)
        state >= 0 && it.moveToFirst() && it.getInt(state) != 0
    } ?: false
} catch (e: Exception) {
    Log.w("koan", "Android Auto did not say whether a car is connected", e)
    false
}
