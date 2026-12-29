package dev.ahmedmohamed.hayaitts.tts

import android.media.AudioFormat
import android.provider.Settings
import android.speech.tts.SynthesisCallback
import android.speech.tts.SynthesisRequest
import android.speech.tts.TextToSpeech
import android.speech.tts.TextToSpeechService
import android.speech.tts.Voice
import co.touchlab.kermit.Logger
import dev.ahmedmohamed.hayaitts.BuildConfig
import dev.ahmedmohamed.hayaitts.data.playground.PitchResampler
import dev.ahmedmohamed.hayaitts.data.playground.VoiceTuning
import dev.ahmedmohamed.hayaitts.data.playground.VoiceTuningRepository
import dev.ahmedmohamed.hayaitts.data.voices.parseLocale
import dev.ahmedmohamed.hayaitts.domain.model.InstalledVoice
import dev.ahmedmohamed.hayaitts.domain.repo.SettingsRepository
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.json.JSONArray
import org.json.JSONObject
import org.koin.core.context.GlobalContext
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.util.Locale
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

private const val REMOTE_VOICE_PREFIX = "remote:"

/** How long a discovered voice list stays authoritative. */
private const val REMOTE_VOICE_TTL_MS = 60_000L

/** Bounded so a dead server cannot stall the voice-list binder call. */
private const val REMOTE_VOICES_CONNECT_TIMEOUT_MS = 800
private const val REMOTE_VOICES_READ_TIMEOUT_MS = 1_500

/**
 * System-wide TTS engine. Iterates every voice the user has installed
 * (Room), exposing each one to the TTS framework via [onGetVoices].
 *
 * Locale resolution: when the framework picks a [language/country] the
 * framework calls [onIsLanguageAvailable]; we return `LANG_AVAILABLE` if any
 * installed voice tags it (BCP-47 prefix match). The actual voice picked is
 * decided by [SynthesisRequest.voiceName].
 */
class HayaiTtsService : TextToSpeechService() {

    private val log = Logger.withTag("HayaiTtsService")

    override fun onCreate() {
        super.onCreate()
        // Warm the voice cache so the first getVoices() call is instant.
        val base = remoteBaseUrl()
        if (base.isNotEmpty()) refreshRemoteVoicesAsync(base)
    }

    /**
     * Base URL of an optional remote TTS provider (phoneme-farm), no trailing
     * slash. Resolved per call so it can change without rebuilding or
     * restarting the service:
     *
     *  1. Settings.Global `hayai_remote_tts_url`
     *     (`adb shell settings put global hayai_remote_tts_url http://host:8777`)
     *  2. SharedPreferences `hayai_remote` / `url` — written by the Settings
     *     screen and by RemoteConfigReceiver (adb broadcast)
     *  3. BuildConfig.REMOTE_TTS_URL (build-time default, may be empty)
     */
    private fun remoteBaseUrl(): String {
        val global = runCatching {
            Settings.Global.getString(contentResolver, "hayai_remote_tts_url")
        }.getOrNull()
        val stored = getSharedPreferences("hayai_remote", MODE_PRIVATE)
            .getString("url", null)
        return (global ?: stored ?: BuildConfig.REMOTE_TTS_URL)
            .orEmpty()
            .trim()
            .trimEnd('/')
    }

    /** Connection of the utterance currently streaming from the remote server. */
    @Volatile
    private var remoteConnection: HttpURLConnection? = null

    // ── Remote voice discovery ─────────────────────────────────────────────
    // GET {base}/voices is the source of truth. onGetVoices() is a binder
    // call, so only the first query for a URL touches the network; afterwards
    // the cache is served and refreshed on a daemon thread.
    private val remoteVoiceExecutor =
        Executors.newSingleThreadExecutor { runnable ->
            Thread(runnable, "remote-voices").apply { isDaemon = true }
        }
    private val remoteVoiceRefreshInFlight = AtomicBoolean(false)

    @Volatile private var remoteVoiceCache: List<Voice> = emptyList()
    @Volatile private var remoteVoiceCacheUrl: String = ""
    @Volatile private var remoteVoiceCacheAt: Long = 0L
    @Volatile private var remoteVoiceAttemptAt: Long = 0L

    private fun isRemoteVoice(name: String?): Boolean =
        name != null && name.startsWith(REMOTE_VOICE_PREFIX) && remoteBaseUrl().isNotEmpty()

    @Volatile private var stopRequested: Boolean = false
    @Volatile private var lastSelectedVoiceId: String = ""

    override fun onIsLanguageAvailable(lang: String?, country: String?, variant: String?): Int {
        val voices = runtimeOrNull()?.listAvailableVoices().orEmpty()
        val requested = buildBcp47(lang, country, variant)
        return when {
            requested.isEmpty() -> TextToSpeech.LANG_NOT_SUPPORTED
            voices.any { it.matchesLocale(requested) } -> TextToSpeech.LANG_AVAILABLE
            voices.any { it.matchesLanguage(lang) } -> TextToSpeech.LANG_AVAILABLE
            // A remote provider makes the engine English-capable even with no
            // local voices installed (fresh device, remote-only setup).
            remoteBaseUrl().isNotEmpty() &&
                requested.startsWith("en", ignoreCase = true) ->
                TextToSpeech.LANG_AVAILABLE
            else -> TextToSpeech.LANG_NOT_SUPPORTED
        }
    }

    override fun onLoadLanguage(lang: String?, country: String?, variant: String?): Int =
        onIsLanguageAvailable(lang, country, variant)

    override fun onGetLanguage(): Array<String> {
        // The framework expects ISO-639 alpha-3 + ISO-3166 alpha-3 + variant.
        // For the currently selected voice, derive these from its first
        // language tag. Defaults to eng/USA so the framework treats the engine
        // as English-capable when no synthesis has run yet.
        val voice = runtimeOrNull()?.listAvailableVoices()?.firstOrNull { it.voiceId == lastSelectedVoiceId }
        val tag = voice?.languages?.firstOrNull() ?: "en-US"
        val locale = parseLocale(tag)
        return arrayOf(locale.isO3Language.ifEmpty { "eng" }, runCatching { locale.isO3Country }.getOrDefault("USA"), "")
    }

    override fun onGetVoices(): List<Voice> {
        val remote = remoteVoices()
        val voices = runtimeOrNull()?.listAvailableVoices().orEmpty()
        return remote + voices.flatMap { voice ->
            if (voice.speakers.size > 1) {
                voice.speakers.map { speaker ->
                    val voiceName = "${voice.voiceId}#${speaker.id}#${speaker.name}"
                    val locale = parseLocale(voice.languages.firstOrNull() ?: "en-US")
                    Voice(
                        voiceName,
                        locale,
                        Voice.QUALITY_NORMAL,
                        Voice.LATENCY_NORMAL,
                        /* requiresNetworkConnection = */ false,
                        /* features = */ emptySet(),
                    )
                }
            } else {
                listOf(voice.toFrameworkVoice())
            }
        }
    }

    /**
     * Picks the voice used when the framework requests a language without an
     * explicit voice (TextToSpeech.setLanguage, Select to Speak / Read aloud).
     *
     * The base implementation derives a BCP-47 tag from the (lang, country,
     * variant) triple and validates it with [onIsValidVoiceName]. Hayai's
     * voice names are catalog ids or `remote:<speaker>`, not locale tags, so
     * that check fails and the framework reports "Couldn't find the default
     * voice" — even when a configured remote provider (or a local voice) is
     * available.
     *
     * Select the first advertised voice whose locale matches the requested
     * language, falling back to the first advertised voice so a configured
     * provider is always usable.
     */
    override fun onGetDefaultVoiceNameFor(
        lang: String?,
        country: String?,
        variant: String?,
    ): String? {
        val voices = onGetVoices()
        if (voices.isEmpty()) return null
        if (!lang.isNullOrEmpty()) {
            val requestedLanguage = lang.trim()
            val requestedTag = buildBcp47(lang, country, variant)
            val requested = if (requestedTag.isNotEmpty()) parseLocale(requestedTag) else null
            voices.firstOrNull { voice ->
                val locale = voice.locale
                locale.language.equals(requestedLanguage, ignoreCase = true) ||
                    runCatching { locale.isO3Language }
                        .getOrNull()
                        ?.equals(requestedLanguage, ignoreCase = true) == true ||
                    (requested != null && locale.language.equals(requested.language, true))
            }?.let { return it.name }
        }
        return voices.first().name
    }

    override fun onIsValidVoiceName(name: String?): Int =
        if (isRemoteVoice(name) || resolveVoiceName(name) != null) {
            TextToSpeech.SUCCESS
        } else {
            TextToSpeech.ERROR
        }

    override fun onLoadVoice(name: String?): Int {
        if (isRemoteVoice(name)) {
            lastSelectedVoiceId = name!!
            return TextToSpeech.SUCCESS
        }
        if (resolveVoiceName(name) == null) return TextToSpeech.ERROR
        lastSelectedVoiceId = name!!
        return TextToSpeech.SUCCESS
    }

    /**
     * Parse a framework voice name and validate it against the installed
     * catalog. Returns the resolved [InstalledVoice] (and optionally the
     * speaker id parsed from a `voiceId#speakerId#name` form) on success, or
     * null if the name is malformed or unknown.
     */
    private fun resolveVoiceName(name: String?): InstalledVoice? {
        if (name.isNullOrEmpty()) return null
        val (voiceId, speakerId) = parseVoiceName(name)
        val voice = runtimeOrNull()?.listAvailableVoices().orEmpty()
            .firstOrNull { it.voiceId == voiceId } ?: return null
        if (speakerId != null && voice.speakers.none { it.id == speakerId }) return null
        return voice
    }

    /**
     * Voice names exposed via [onGetVoices] use the form
     * `voiceId#speakerId#speakerName` for multi-speaker models and plain
     * `voiceId` otherwise. This helper recovers both parts.
     */
    private fun parseVoiceName(name: String): Pair<String, Int?> {
        if (name.isEmpty()) return "" to null
        val parts = name.split("#", limit = 3)
        val voiceId = parts[0]
        val speakerId = parts.getOrNull(1)?.toIntOrNull()
        return voiceId to speakerId
    }

    override fun onStop() {
        stopRequested = true
        runCatching { remoteConnection?.disconnect() }
    }

    override fun onSynthesizeText(request: SynthesisRequest, callback: SynthesisCallback) {
        stopRequested = false

        val rawText = request.charSequenceText?.toString().orEmpty()
        val text = if (rawText.length > MAX_TEXT_LENGTH) {
            rawText.substring(0, MAX_TEXT_LENGTH)
        } else rawText

        val selectedVoiceName = request.voiceName ?: lastSelectedVoiceId
        if (isRemoteVoice(selectedVoiceName)) {
            synthesiseRemote(selectedVoiceName!!, text, request.speechRate, callback)
            return
        }

        val runtime = try {
            SherpaTtsRuntime.get(applicationContext)
        } catch (t: Throwable) {
            log.e(t) { "Failed to initialise SherpaTtsRuntime" }
            callback.error()
            return
        }

        val requestVoiceName = request.voiceName ?: lastSelectedVoiceId
        val requestLanguageHint = buildBcp47(
            request.language,
            request.country,
            request.variant,
        ).ifBlank { null }
        val (selectedVoiceId, selectedSpeakerId) = parseVoiceName(requestVoiceName)
        val (fallbackVoiceId, _) = parseVoiceName(lastSelectedVoiceId)

        val candidates = runtime.listAvailableVoices()
        val voice = candidates.firstOrNull { it.voiceId == selectedVoiceId }
            ?: candidates.firstOrNull { it.voiceId == fallbackVoiceId }
            ?: candidates.firstOrNull { it.bundled }
            ?: candidates.firstOrNull()
            ?: run {
                log.e { "No voices available" }
                callback.error()
                return
            }

        if (text.isEmpty()) {
            if (callback.start(voice.sampleRateHz, AudioFormat.ENCODING_PCM_16BIT, 1) ==
                TextToSpeech.SUCCESS
            ) callback.done()
            return
        }

        val tuningRepo = runCatching { GlobalContext.get().get<VoiceTuningRepository>() }.getOrNull()
        val tuning = tuningRepo?.let { repo ->
            runCatching { runBlocking { repo.tuningFor(voice.voiceId).first() } }.getOrNull()
        } ?: VoiceTuning.Default

        val requestSpeed = (request.speechRate.toFloat() / 100f).coerceIn(0.5f, 2.0f)
        val speed = (requestSpeed * tuning.speed).coerceIn(0.5f, 2.0f)

        val settingsRepo = runCatching { GlobalContext.get().get<SettingsRepository>() }.getOrNull()
        val defaultSpeaker = settingsRepo?.let { repo ->
            runCatching { runBlocking { repo.defaultSpeakerByVoice.first()[voice.voiceId] } }.getOrNull()
        }

        val sid = selectedSpeakerId
            ?: request.params?.getString("speakerId")?.toIntOrNull()
            ?: defaultSpeaker
            ?: voice.speakers.firstOrNull()?.id
            ?: 0

        val sampleRate = try {
            runtime.sampleRateOf(voice.voiceId, languageHint = requestLanguageHint)
        } catch (t: Throwable) {
            log.e(t) { "Could not load voice ${voice.voiceId}" }
            callback.error()
            return
        }

        // Prefer true streaming: sherpa-onnx hands over audio chunks as they
        // are generated, so the first sample reaches the framework after the
        // first chunk instead of after the whole utterance. If the native call
        // fails before producing audio, fall back to sentence pipelining.
        val started =
            streamNatively(
                runtime = runtime,
                voiceId = voice.voiceId,
                text = text,
                sid = sid,
                speed = speed,
                tuning = tuning,
                languageHint = requestLanguageHint,
                sampleRate = sampleRate,
                callback = callback,
            ) ||
            streamBySentence(
                runtime = runtime,
                voiceId = voice.voiceId,
                text = text,
                sid = sid,
                speed = speed,
                tuning = tuning,
                languageHint = requestLanguageHint,
                sampleRate = sampleRate,
                callback = callback,
            )

        if (!started) {
            // Nothing synthesised: close the utterance so clients do not wait
            // for audio that will never come.
            if (callback.start(
                    sampleRate,
                    AudioFormat.ENCODING_PCM_16BIT,
                    /* channelCount = */ 1,
                ) == TextToSpeech.SUCCESS
            ) {
                callback.done()
            }
            return
        }
        callback.done()
    }

    /**
     * Native streaming: sherpa-onnx invokes [ChunkSink] on its own worker
     * thread, which only enqueues chunks. A dedicated writer thread performs
     * every [SynthesisCallback] call, because those must not be made from the
     * native thread.
     *
     * @return true when at least one chunk reached the framework.
     */
    private fun streamNatively(
        runtime: SherpaTtsRuntime,
        voiceId: String,
        text: String,
        sid: Int,
        speed: Float,
        tuning: VoiceTuning,
        languageHint: String?,
        sampleRate: Int,
        callback: SynthesisCallback,
    ): Boolean {
        val queue = java.util.concurrent.LinkedBlockingQueue<FloatArray>(16)
        val stopped = java.util.concurrent.atomic.AtomicBoolean(false)
        val writerDone = java.util.concurrent.CountDownLatch(1)
        var started = false

        val writer = Thread {
            try {
                while (true) {
                    val chunk = queue.take()
                    if (chunk.isEmpty() || stopRequested) break
                    if (!started) {
                        if (callback.start(
                                sampleRate,
                                AudioFormat.ENCODING_PCM_16BIT,
                                /* channelCount = */ 1,
                            ) != TextToSpeech.SUCCESS
                        ) {
                            return@Thread
                        }
                        started = true
                    }
                    val samples = if (kotlin.math.abs(tuning.pitch - 1f) < 0.001f) {
                        chunk
                    } else {
                        PitchResampler.resample(chunk, tuning.pitch)
                    }
                    streamPcm(callback, samples)
                }
            } catch (t: Throwable) {
                log.e(t) { "writer thread failed" }
            } finally {
                writerDone.countDown()
            }
        }
        writer.start()

        val sink = ChunkSink(queue, stopped)
        try {
            runtime.synthesizeStreamingNative(
                voiceId = voiceId,
                text = text,
                sid = sid,
                speed = speed,
                lengthScale = tuning.lengthScale,
                noiseScale = tuning.noiseScale,
                noiseScaleW = tuning.noiseScaleW,
                languageHint = languageHint,
                sink = sink,
            )
        } catch (t: Throwable) {
            log.e(t) { "native streaming failed: ${t.message}" }
            stopped.set(true)
        } finally {
            queue.put(FloatArray(0))
            writerDone.await(3, java.util.concurrent.TimeUnit.SECONDS)
        }
        log.i { "native streaming finished: ${sink.chunkCount} chunks, started=$started" }
        return started
    }

    /**
     * Sentence pipelining: synthesise sentence by sentence and stream each one
     * as soon as it exists. Used when native streaming is unavailable.
     *
     * @return true when at least one sentence reached the framework.
     */
    private fun streamBySentence(
        runtime: SherpaTtsRuntime,
        voiceId: String,
        text: String,
        sid: Int,
        speed: Float,
        tuning: VoiceTuning,
        languageHint: String?,
        sampleRate: Int,
        callback: SynthesisCallback,
    ): Boolean {
        var started = false
        try {
            for ((index, piece) in splitForStreaming(text).withIndex()) {
                if (stopRequested) break
                val t0 = System.currentTimeMillis()
                val output = runtime.synthesize(
                    voiceId = voiceId,
                    text = piece,
                    sid = sid,
                    speed = speed,
                    pitch = tuning.pitch,
                    lengthScale = tuning.lengthScale,
                    noiseScale = tuning.noiseScale,
                    noiseScaleW = tuning.noiseScaleW,
                    languageHint = languageHint,
                )
                if (stopRequested) break
                log.i {
                    "streamed sentence ${index + 1}: " +
                        "${output.samples.size * 1000L / output.sampleRate}ms audio in " +
                        "${System.currentTimeMillis() - t0}ms (${piece.length} chars)"
                }
                if (!started) {
                    if (callback.start(
                            output.sampleRate,
                            AudioFormat.ENCODING_PCM_16BIT,
                            /* channelCount = */ 1,
                        ) != TextToSpeech.SUCCESS
                    ) {
                        return false
                    }
                    started = true
                }
                streamPcm(callback, output.samples)
            }
        } catch (t: Throwable) {
            log.e(t) { "sentence pipelining failed: ${t.message}" }
        }
        return started
    }

    /**
     * Voices the server advertises via `GET /voices`, as framework [Voice]s.
     *
     * The first query for a configured URL fetches synchronously (bounded by
     * short timeouts) so the caller sees the full list immediately. Later
     * queries serve the cache and refresh it in the background once it is
     * older than [REMOTE_VOICE_TTL_MS]. Until discovery succeeds the legacy
     * `remote:af` voice is advertised so the provider is never invisible.
     */
    private fun remoteVoices(): List<Voice> {
        val base = remoteBaseUrl()
        if (base.isEmpty()) return emptyList()
        val now = System.currentTimeMillis()
        synchronized(this) {
            if (remoteVoiceCacheUrl != base) {
                remoteVoiceCache = emptyList()
                remoteVoiceCacheUrl = base
                remoteVoiceCacheAt = 0L
                remoteVoiceAttemptAt = 0L
            }
            if (remoteVoiceCache.isNotEmpty() && now - remoteVoiceCacheAt < REMOTE_VOICE_TTL_MS) {
                return remoteVoiceCache
            }
            if (remoteVoiceCache.isEmpty() && now - remoteVoiceAttemptAt < REMOTE_VOICE_TTL_MS) {
                // Discovery failed recently; do not block every caller on it.
                return fallbackRemoteVoices()
            }
            if (remoteVoiceCache.isEmpty()) {
                val discovered = fetchRemoteVoicesBlocking(base)
                remoteVoiceAttemptAt = now
                if (discovered != null && discovered.isNotEmpty()) {
                    remoteVoiceCache = discovered
                    remoteVoiceCacheAt = System.currentTimeMillis()
                }
                return remoteVoiceCache.ifEmpty { fallbackRemoteVoices() }
            }
        }
        // Usable but stale: refresh off the binder thread.
        refreshRemoteVoicesAsync(base)
        return remoteVoiceCache
    }

    private fun fallbackRemoteVoices(): List<Voice> = listOf(
        Voice(
            REMOTE_VOICE_PREFIX + "af",
            Locale.US,
            Voice.QUALITY_HIGH,
            Voice.LATENCY_NORMAL,
            /* requiresNetworkConnection = */ true,
            /* features = */ emptySet(),
        )
    )

    private fun refreshRemoteVoicesAsync(base: String) {
        if (!remoteVoiceRefreshInFlight.compareAndSet(false, true)) return
        remoteVoiceExecutor.execute {
            try {
                val discovered = fetchRemoteVoices(base)
                if (discovered != null && discovered.isNotEmpty()) {
                    synchronized(this) {
                        if (remoteBaseUrl() == base) {
                            remoteVoiceCache = discovered
                            remoteVoiceCacheUrl = base
                            remoteVoiceCacheAt = System.currentTimeMillis()
                        }
                    }
                }
            } finally {
                remoteVoiceRefreshInFlight.set(false)
            }
        }
    }

    /**
     * Runs the fetch on the discovery thread and waits briefly. onGetVoices()
     * is called on the main thread, where a direct socket connect raises
     * NetworkOnMainThreadException; this keeps the network off that thread
     * while still letting the first voice-list query return the full list.
     */
    private fun fetchRemoteVoicesBlocking(base: String, waitMs: Long = 1_200): List<Voice>? {
        val result = AtomicReference<List<Voice>?>(null)
        val latch = CountDownLatch(1)
        remoteVoiceExecutor.execute {
            try {
                result.set(fetchRemoteVoices(base))
            } finally {
                latch.countDown()
            }
        }
        return if (latch.await(waitMs, TimeUnit.MILLISECONDS)) result.get() else null
    }

    /** Returns null when the server is unreachable or the payload is unusable. */
    private fun fetchRemoteVoices(base: String): List<Voice>? {
        val url = URL("$base/voices")
        var connection: HttpURLConnection? = null
        return try {
            connection = (url.openConnection() as HttpURLConnection).apply {
                connectTimeout = REMOTE_VOICES_CONNECT_TIMEOUT_MS
                readTimeout = REMOTE_VOICES_READ_TIMEOUT_MS
                requestMethod = "GET"
            }
            val code = connection.responseCode
            if (code != HttpURLConnection.HTTP_OK) {
                log.w { "remote voice discovery HTTP $code from ${url.host}" }
                return null
            }
            val body = connection.inputStream.bufferedReader().use { it.readText() }
            val providers = JSONObject(body).optJSONArray("providers") ?: JSONArray()
            val discovered = LinkedHashMap<String, Voice>()
            for (p in 0 until providers.length()) {
                val provider = providers.optJSONObject(p) ?: continue
                val family = provider.optString("family")
                val voices = provider.optJSONArray("voices") ?: continue
                for (v in 0 until voices.length()) {
                    val entry = voices.optJSONObject(v) ?: continue
                    val id = entry.optString("id")
                    if (id.isEmpty()) continue
                    val name = REMOTE_VOICE_PREFIX + id
                    discovered[name] = Voice(
                        name,
                        parseLocale(entry.optString("language", "en-US")),
                        if (family == "kokoro") Voice.QUALITY_HIGH else Voice.QUALITY_NORMAL,
                        Voice.LATENCY_NORMAL,
                        /* requiresNetworkConnection = */ true,
                        /* features = */ emptySet(),
                    )
                }
            }
            val result = discovered.values.sortedBy { it.name }
            log.i { "remote voice discovery: ${result.size} voices from ${url.host}" }
            result
        } catch (t: Throwable) {
            log.w {
                "remote voice discovery failed for ${url.host}: " +
                    (t.message ?: t.javaClass.simpleName)
            }
            null
        } finally {
            runCatching { connection?.disconnect() }
        }
    }

    /**
     * Streams an utterance from the remote TTS server (phoneme-farm).
     *
     * The server answers with chunked PCM16LE mono and an `X-Sample-Rate`
     * header; chunks are forwarded to the framework as they arrive. Requests
     * are independent utterances, so cancellation is a socket disconnect.
     */
    private fun synthesiseRemote(
        voice: String,
        text: String,
        speechRate: Int,
        callback: SynthesisCallback,
    ) {
        val voiceName = voice.removePrefix(REMOTE_VOICE_PREFIX)
        val speed = (speechRate / 100f).coerceIn(0.25f, 4f)
        val url = URL(
            "${remoteBaseUrl()}/tts?text=" + URLEncoder.encode(text, "UTF-8") +
                "&voice=" + URLEncoder.encode(voiceName, "UTF-8") +
                "&speed=" + speed
        )
        val started = System.currentTimeMillis()
        var connection: HttpURLConnection? = null
        var startedAudio = false
        try {
            connection = (url.openConnection() as HttpURLConnection).apply {
                connectTimeout = 3000
                readTimeout = 20000
                requestMethod = "GET"
            }
            remoteConnection = connection
            // Measure the layers separately: DNS+TCP, request->headers, and
            // headers->first audio (server-side first-chunk synthesis).
            connection.connect()
            val connectedAt = System.currentTimeMillis()
            val code = connection.responseCode
            val headersAt = System.currentTimeMillis()
            if (code != HttpURLConnection.HTTP_OK) {
                log.e { "remote TTS HTTP $code for $url" }
                callback.error()
                return
            }
            val sampleRate = connection.getHeaderField("X-Sample-Rate")
                ?.toIntOrNull() ?: 24000
            // Report the start only when the first audio arrives: the server
            // sends headers before it begins synthesising, so starting here
            // would repeat the "playing while silent" bug fixed elsewhere.
            // HTTP reads can return an odd number of bytes. Forwarding an odd
            // count shifts the 16-bit sample grid by one byte for the rest of
            // the utterance, which the audio hardware renders as white noise.
            // Keep a one-byte carry so only whole samples are delivered.
            val buffer = ByteArray(16 * 1024 + 1)
            var carry = -1
            connection.inputStream.use { input ->
                while (!stopRequested) {
                    var start = 0
                    if (carry >= 0) {
                        buffer[0] = carry.toByte()
                        start = 1
                    }
                    val read = input.read(buffer, start, buffer.size - start)
                    if (read <= 0) break
                    if (!startedAudio) {
                        val now = System.currentTimeMillis()
                        log.i {
                            "remote timing connect=${connectedAt - started}ms " +
                                "headers=${headersAt - connectedAt}ms " +
                                "first_byte=${now - headersAt}ms " +
                                "total=${now - started}ms"
                        }
                    }
                    val total = start + read
                    val even = total and 1.inv()
                    if (!startedAudio) {
                        if (callback.start(
                                sampleRate,
                                AudioFormat.ENCODING_PCM_16BIT,
                                /* channelCount = */ 1,
                            ) != TextToSpeech.SUCCESS
                        ) {
                            return
                        }
                        startedAudio = true
                    }
                    var offset = 0
                    while (offset < even && !stopRequested) {
                        val take = minOf(callback.maxBufferSize, even - offset)
                        if (callback.audioAvailable(buffer, offset, take) !=
                            TextToSpeech.SUCCESS
                        ) {
                            return
                        }
                        offset += take
                    }
                    carry = if (total != even) buffer[total - 1].toInt() and 0xFF else -1
                }
            }
            callback.done()
            log.i {
                "remote utterance done in ${System.currentTimeMillis() - started}ms " +
                    "(voice=$voiceName, ${text.length} chars)"
            }
        } catch (t: Throwable) {
            log.e(t) { "remote TTS failed for ${url.host}" }
            if (!startedAudio) {
                callback.error()
            } else {
                runCatching { callback.done() }
            }
        } finally {
            remoteConnection = null
            runCatching { connection?.disconnect() }
        }
    }

    private fun runtimeOrNull(): SherpaTtsRuntime? = runCatching {
        SherpaTtsRuntime.get(applicationContext)
    }.getOrNull()

    private fun InstalledVoice.toFrameworkVoice(): Voice {
        val locale = parseLocale(languages.firstOrNull() ?: "en-US")
        return Voice(
            voiceId,
            locale,
            Voice.QUALITY_NORMAL,
            Voice.LATENCY_NORMAL,
            /* requiresNetworkConnection = */ false,
            /* features = */ emptySet(),
        )
    }

    private fun InstalledVoice.matchesLocale(bcp47: String): Boolean = languages.any {
        it.equals(bcp47, ignoreCase = true)
    }

    private fun InstalledVoice.matchesLanguage(lang: String?): Boolean {
        if (lang.isNullOrEmpty()) return false
        val target = parseLocale(lang).language
        if (target.isEmpty()) return false
        return languages.any { parseLocale(it).language.equals(target, ignoreCase = true) }
    }

    /**
     * Best-effort BCP-47 builder for the (lang, country, variant) triple the
     * framework hands us. The framework uses ISO-639 alpha-3 for lang and
     * ISO-3166 alpha-3 for country; we convert via [Locale] so the comparison
     * with the catalog's BCP-47 tags (alpha-2) works.
     */
    private fun buildBcp47(lang: String?, country: String?, variant: String?): String {
        if (lang.isNullOrEmpty()) return ""
        // Locale(String) does not accept ISO-639 alpha-3 reliably; build via Builder.
        val locale = runCatching {
            val builder = Locale.Builder()
            // Try alpha-2 first; if the input is alpha-3, Locale.forLanguageTag handles it.
            val candidate = Locale.forLanguageTag(lang)
            if (candidate.language.isEmpty()) {
                builder.setLanguage(lang.lowercase()).build()
            } else {
                candidate
            }
        }.getOrNull() ?: return ""
        val final = if (!country.isNullOrEmpty()) {
            runCatching {
                Locale.Builder()
                    .setLanguage(locale.language)
                    .setRegion(country)
                    .build()
            }.getOrDefault(locale)
        } else locale
        return final.toLanguageTag()
    }

    /**
     * Splits an utterance into sentence-sized pieces for pipelined synthesis.
     * Conservative on purpose: initials ("Robert J. Green"), common
     * abbreviations and decimals do not end a sentence, and over-long
     * sentences are cut at commas so no single piece blocks playback for long.
     */
    private fun splitForStreaming(text: String): List<String> {
        val maxPiece = 220
        val abbreviations = setOf(
            "mr", "mrs", "ms", "dr", "prof", "rev", "sen", "rep", "gov", "gen",
            "lt", "col", "capt", "sgt", "jr", "sr", "st", "vs", "etc", "approx",
            "fig", "no", "inc", "ltd", "co", "dept", "univ", "ave", "blvd", "rd",
            "jan", "feb", "mar", "apr", "jun", "jul", "aug", "sep", "sept", "oct",
            "nov", "dec", "am", "pm",
        )

        val pieces = mutableListOf<String>()
        val current = StringBuilder()
        var i = 0
        while (i < text.length) {
            val c = text[i]
            current.append(c)
            if (c != '.' && c != '!' && c != '?' && c != '…') {
                i++
                continue
            }
            var j = i + 1
            while (j < text.length && text[j] in ".!?…\"”’)]") {
                current.append(text[j])
                j++
            }
            val nextIsSpaceOrEnd = j >= text.length || text[j].isWhitespace()
            val wordBefore = current.toString()
                .dropLastWhile { it in ".!?…\"”’)]" }
                .split(' ', '\n', '\t', '\u00a0', '(', '“', '"', '\'')
                .lastOrNull()
                ?.lowercase()
                ?.trim() ?: ""
            val singleInitial = wordBefore.length == 1 && wordBefore[0].isLetter()
            val decimal = i > 0 && i + 1 < text.length &&
                text[i - 1].isDigit() && text[i + 1].isDigit()
            val realEnd = nextIsSpaceOrEnd && !singleInitial && !decimal &&
                wordBefore !in abbreviations
            if (realEnd || current.length >= maxPiece) {
                pieces.add(current.toString().trim())
                current.clear()
            }
            i = j
        }
        if (current.isNotBlank()) pieces.add(current.toString().trim())

        val bounded = mutableListOf<String>()
        for (piece in pieces) {
            var rest = piece
            while (rest.length > maxPiece) {
                val window = rest.substring(0, maxPiece)
                val cut = window.lastIndexOfAny(charArrayOf(',', ';', ':', '—'))
                if (cut < 40) {
                    bounded.add(rest.substring(0, maxPiece).trim())
                    rest = rest.substring(maxPiece).trim()
                } else {
                    bounded.add(rest.substring(0, cut + 1).trim())
                    rest = rest.substring(cut + 1).trim()
                }
            }
            if (rest.isNotBlank()) bounded.add(rest)
        }
        return bounded.filter { it.isNotBlank() }
    }

    /**
     * Convert sherpa-onnx's float samples (-1..1) to little-endian 16-bit PCM
     * and stream them through [SynthesisCallback.audioAvailable] in chunks no
     * larger than [SynthesisCallback.maxBufferSize].
     */
    private fun streamPcm(callback: SynthesisCallback, samples: FloatArray) {
        val maxBufferBytes = callback.maxBufferSize.coerceAtLeast(BYTES_PER_SAMPLE * 64)
        val chunkBytes = (maxBufferBytes and 0x7FFFFFFE)
        val samplesPerChunk = chunkBytes / BYTES_PER_SAMPLE
        val buffer = ByteArray(chunkBytes)

        var sampleCursor = 0
        while (sampleCursor < samples.size && !stopRequested) {
            val remaining = samples.size - sampleCursor
            val take = minOf(samplesPerChunk, remaining)
            var writeIdx = 0
            for (i in 0 until take) {
                val f = samples[sampleCursor + i]
                val clamped = when {
                    f >= 1.0f -> Short.MAX_VALUE.toInt()
                    f <= -1.0f -> Short.MIN_VALUE.toInt()
                    else -> (f * Short.MAX_VALUE).toInt()
                }
                buffer[writeIdx] = (clamped and 0xFF).toByte()
                buffer[writeIdx + 1] = ((clamped shr 8) and 0xFF).toByte()
                writeIdx += 2
            }
            if (callback.audioAvailable(buffer, 0, writeIdx) != TextToSpeech.SUCCESS) return
            sampleCursor += take
        }
    }

    private companion object {
        const val BYTES_PER_SAMPLE = 2
        const val MAX_TEXT_LENGTH = 2000
    }
}
