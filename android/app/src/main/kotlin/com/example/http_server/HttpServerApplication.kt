package com.example.http_server

import android.app.Application
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.os.BatteryManager
import androidx.core.content.ContextCompat
import org.json.JSONObject
import java.io.File

data class BatterySnapshot(
    val level: Int,
    val isCharging: Boolean,
    val updatedAtMs: Long,
) {
    fun toMap(): Map<String, Any> = mapOf(
        "level" to level,
        "isCharging" to isCharging,
        "updatedAtMs" to updatedAtMs,
    )

    fun toJsonString(): String = JSONObject().apply {
        put("level", level)
        put("isCharging", isCharging)
        put("updatedAtMs", updatedAtMs)
    }.toString()
}

class HttpServerApplication : Application() {
    companion object {
        const val BATTERY_STATE_FILENAME = "battery_state.json"

        fun readBatterySnapshot(context: Context, intent: Intent? = null): BatterySnapshot? {
            val batteryIntent = intent ?: context.registerReceiver(
                null,
                IntentFilter(Intent.ACTION_BATTERY_CHANGED)
            )

            var levelPct = -1
            var isCharging = false

            if (batteryIntent != null) {
                val rawLevel = batteryIntent.getIntExtra(BatteryManager.EXTRA_LEVEL, -1)
                val scale = batteryIntent.getIntExtra(BatteryManager.EXTRA_SCALE, -1)
                if (rawLevel >= 0 && scale > 0) {
                    levelPct = ((rawLevel * 100f) / scale).toInt().coerceIn(0, 100)
                }
                val status = batteryIntent.getIntExtra(
                    BatteryManager.EXTRA_STATUS,
                    BatteryManager.BATTERY_STATUS_UNKNOWN
                )
                isCharging = status == BatteryManager.BATTERY_STATUS_CHARGING ||
                    status == BatteryManager.BATTERY_STATUS_FULL
            }

            if (levelPct < 0) {
                val bm = context.getSystemService(Context.BATTERY_SERVICE) as? BatteryManager
                val cap = bm?.getIntProperty(BatteryManager.BATTERY_PROPERTY_CAPACITY) ?: -1
                if (cap in 0..100) {
                    levelPct = cap
                }
                if (bm != null && !isCharging) {
                    isCharging = bm.isCharging
                }
            }

            if (levelPct !in 0..100) return null
            return BatterySnapshot(
                level = levelPct,
                isCharging = isCharging,
                updatedAtMs = System.currentTimeMillis(),
            )
        }

        fun persistBatterySnapshot(context: Context, intent: Intent? = null) {
            val snapshot = readBatterySnapshot(context, intent) ?: return
            try {
                val dir = context.filesDir
                if (!dir.exists()) {
                    dir.mkdirs()
                }
                val target = File(dir, BATTERY_STATE_FILENAME)
                val tmp = File(dir, "$BATTERY_STATE_FILENAME.tmp")
                tmp.writeText(snapshot.toJsonString(), Charsets.UTF_8)
                if (!tmp.renameTo(target)) {
                    target.writeText(snapshot.toJsonString(), Charsets.UTF_8)
                    tmp.delete()
                }
            } catch (_: Exception) {
            }
        }
    }

    private val batteryReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context, intent: Intent?) {
            persistBatterySnapshot(context, intent)
        }
    }

    override fun onCreate() {
        super.onCreate()
        persistBatterySnapshot(this)
        ContextCompat.registerReceiver(
            this,
            batteryReceiver,
            IntentFilter(Intent.ACTION_BATTERY_CHANGED),
            ContextCompat.RECEIVER_NOT_EXPORTED
        )
    }
}
