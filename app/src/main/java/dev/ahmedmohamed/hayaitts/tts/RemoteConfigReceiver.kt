package dev.ahmedmohamed.hayaitts.tts

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.util.Log

/**
 * Sets the remote TTS server URL without rebuilding the app.
 *
 * The TTS engine resolves the URL on every synthesis, so a change applies to
 * the next utterance (and the advertised remote voice appears after the
 * framework next lists voices).
 *
 *   adb shell am broadcast -n dev.ahmedmohamed.hayaitts/.tts.RemoteConfigReceiver \
 *     -a dev.ahmedmohamed.hayaitts.SET_REMOTE_TTS --es url http://host:8777
 *
 * The value is stored in SharedPreferences `hayai_remote` / `url`, which takes
 * precedence over the build-time default (`-PremoteTtsUrl=`). A Settings.Global
 * value of the same name, where writable, takes precedence over both.
 */
class RemoteConfigReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != ACTION_SET_REMOTE_TTS) return
        val url = intent.getStringExtra("url")?.trim()?.trimEnd('/')
        if (url.isNullOrEmpty()) {
            Log.w(TAG, "ignoring empty url")
            return
        }
        context.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
            .edit()
            .putString("url", url)
            .apply()
        Log.i(TAG, "remote TTS url set to $url")
    }

    companion object {
        const val ACTION_SET_REMOTE_TTS = "dev.ahmedmohamed.hayaitts.SET_REMOTE_TTS"
        private const val PREFS = "hayai_remote"
        private const val TAG = "HayaiRemote"
    }
}
