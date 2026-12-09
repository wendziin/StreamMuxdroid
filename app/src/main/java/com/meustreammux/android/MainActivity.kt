package com.meustreammux.android

import android.Manifest
import android.app.Activity
import android.content.*
import android.content.pm.PackageManager
import android.content.res.ColorStateList
import android.graphics.Color
import android.graphics.Typeface
import android.graphics.drawable.GradientDrawable
import android.graphics.drawable.RippleDrawable
import android.graphics.drawable.StateListDrawable
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.*
import android.provider.Settings
import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.view.WindowInsets
import android.view.WindowManager
import android.webkit.*
import android.widget.*
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.Inet4Address
import java.net.Proxy
import java.net.URL
import java.util.concurrent.Executors

class MainActivity : Activity() {
    private val local = "http://127.0.0.1:7000"
    private val main = Handler(Looper.getMainLooper())
    private val io = Executors.newSingleThreadExecutor()
    private var visible = false
    private var checkingEngine = false
    private var launchError: String? = null
    private var configLoaded = false

    // ── Paleta (redesign) ──────────────────────────────────────────────────
    private val appBackground = Color.parseColor("#070D17")   // fundo profundo
    private val surface = Color.parseColor("#111A2B")          // card
    private val surfaceElevated = Color.parseColor("#16233A")  // botão/card elevado
    private val border = Color.parseColor("#243650")           // borda sutil
    private val textForegroundColor = Color.parseColor("#EDF4FF")
    private val muted = Color.parseColor("#93A5C0")
    private val accent = Color.parseColor("#5EEAD4")           // teal principal
    private val accentBlue = Color.parseColor("#38BDF8")       // azul de apoio
    private val mint = Color.parseColor("#6EE7B7")             // status online
    private val danger = Color.parseColor("#FCA5A5")

    private lateinit var home: ScrollView
    private lateinit var configuration: LinearLayout
    private lateinit var closeConfig: Button
    private lateinit var logToggle: Button
    private lateinit var logPanel: LinearLayout
    private var localLink: String? = null
    private var lanLink: String? = null
    private lateinit var status: TextView
    private lateinit var toggle: Button
    private lateinit var motor: TextView
    private lateinit var network: TextView
    private lateinit var copyHere: Button
    private lateinit var copyLan: Button
    private lateinit var config: Button
    private lateinit var web: WebView
    private lateinit var logs: TextView
    private lateinit var logScroll: ScrollView

    private val poll = object : Runnable {
        override fun run() {
            if (!visible || checkingEngine) return
            checkingEngine = true
            io.execute {
                val health = if (MuxBackgroundService.enabled) checkEngine() else null
                val connection = runCatching { localConnection() }.getOrDefault(Connection(false, null))
                main.post {
                    checkingEngine = false
                    if (!visible || isDestroyed) return@post
                    render(health, connection)
                    main.removeCallbacks(this)
                    main.postDelayed(this, if (MuxBackgroundService.enabled && health?.online != true) 250 else 1000)
                }
            }
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val root = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            background = gradientBg(
                intArrayOf(Color.parseColor("#05080F"), appBackground, Color.parseColor("#0B1524")),
                dp(0), orientation = GradientDrawable.Orientation.TOP_BOTTOM
            )
        }
        applyInsets(root)

        // Coluna central com largura máxima (legível em TV/paisagem, sem esticar)
        val homeRoot = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER_HORIZONTAL
        }
        val controls = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(20), dp(24), dp(20), dp(28))
        }
        homeRoot.addView(controls, LinearLayout.LayoutParams(-1, -2))
        homeRoot.post {
            val w = minOf(homeRoot.width, dp(680))
            if (controls.layoutParams.width != w) {
                controls.layoutParams.width = w
                controls.requestLayout()
            }
        }
        home = ScrollView(this).apply {
            isFillViewport = true
            addView(homeRoot)
            isScrollbarFadingEnabled = true
        }
        root.addView(home, LinearLayout.LayoutParams(-1, -1))

        // ── Hero ───────────────────────────────────────────────────────────
        val hero = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            background = gradientBg(
                intArrayOf(Color.parseColor("#0E2A4A"), Color.parseColor("#0F766E"), Color.parseColor("#134E4A")),
                dp(24), stroke = Color.parseColor("#2DD4BF")
            )
            setPadding(dp(22), dp(22), dp(22), dp(20))
            elevation = dp(4).toFloat()
        }
        val heading = LinearLayout(this).apply { gravity = Gravity.CENTER_VERTICAL }
        val logoTile = FrameLayout(this).apply {
            background = gradientBg(
                intArrayOf(Color.WHITE, Color.parseColor("#CCFBF1")),
                dp(18), stroke = Color.parseColor("#99F6E4")
            )
            elevation = dp(3).toFloat()
        }
        val logo = ImageView(this).apply {
            setImageResource(R.drawable.ic_launcher_foreground)
            scaleType = ImageView.ScaleType.FIT_CENTER
            setPadding(dp(10), dp(10), dp(10), dp(10))
            importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO
        }
        logoTile.addView(logo, FrameLayout.LayoutParams(-1, -1))
        heading.addView(logoTile, LinearLayout.LayoutParams(dp(64), dp(64)).apply { marginEnd = dp(16) })
        val identity = LinearLayout(this).apply { orientation = LinearLayout.VERTICAL }
        identity.addView(label("MeuStreamMux", 27).apply {
            setTypeface(null, Typeface.BOLD); letterSpacing = 0.01f
        })
        identity.addView(label("Dual-Stream 4K • Áudio PT-BR", 13, Color.parseColor("#CCFBF1")))
        status = label("Parado", 12, Color.parseColor("#CCFBF1")).apply {
            setPadding(dp(12), dp(6), dp(12), dp(6))
            accessibilityLiveRegion = View.ACCESSIBILITY_LIVE_REGION_POLITE
        }
        identity.addView(status, LinearLayout.LayoutParams(-2, -2).apply { topMargin = dp(10) })
        heading.addView(identity, LinearLayout.LayoutParams(0, -2, 1f))
        hero.addView(heading)
        hero.addView(label(
            "Vídeo 4K/1080p pareado com a dublagem certa, entregue em HLS ao Nuvio — direto do aparelho.",
            13, Color.parseColor("#A7F3D0")
        ).apply { setPadding(0, dp(14), 0, 0) })
        controls.addView(hero, LinearLayout.LayoutParams(-1, -2))

        toggle = button(controls, "Ligar Servidor", primary = true) { toggleServer() }
        (toggle.layoutParams as ViewGroup.MarginLayoutParams).topMargin = dp(16)

        // ── Prontidão ──────────────────────────────────────────────────────
        val checklist = card()
        checklist.addView(eyebrow("Prontidão"))
        motor = label("", 14).also { checklist.addView(it) }
        network = label("", 14).also { checklist.addView(it) }
        checklist.addView(label("Na 1ª busca no Nuvio, aguarde ~20s e toque em atualizar (↻)", 13, muted)
            .apply { setPadding(0, dp(8), 0, 0) })
        controls.addView(checklist, LinearLayout.LayoutParams(-1, -2).apply { topMargin = dp(16) })

        controls.addView(eyebrow("Conectar ao Nuvio").apply {
            (layoutParams as? ViewGroup.MarginLayoutParams)?.topMargin = dp(20)
        })
        copyHere = button(controls, "Copiar Link Local (127.0.0.1)") { copy(localLink) }
        copyLan = button(controls, "Copiar Link de Rede (Wi-Fi)") { copy(lanLink) }
        config = button(controls, "Abrir Painel de Configurações", primary = true) { showConfiguration() }
        button(controls, "Otimização de bateria (opcional)") { requestBatteryExemption() }

        // ── Logs ───────────────────────────────────────────────────────────
        val logsHeader = eyebrow("Diagnóstico").apply {
            (layoutParams as? ViewGroup.MarginLayoutParams)?.topMargin = dp(20)
        }
        controls.addView(logsHeader)
        logToggle = button(controls, "Últimos Logs do Servidor  ▾") {
            val expand = logPanel.visibility != View.VISIBLE
            logPanel.visibility = if (expand) View.VISIBLE else View.GONE
            logToggle.text = if (expand) "Últimos Logs do Servidor  ▴" else "Últimos Logs do Servidor  ▾"
            if (expand) logScroll.post { logScroll.scrollTo(0, (logs.height - logScroll.height).coerceAtLeast(0)) }
        }
        logPanel = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            background = rounded(Color.parseColor("#0A111E"), dp(18), border)
            setPadding(dp(14), dp(12), dp(14), dp(14))
            visibility = View.GONE
        }
        button(logPanel, "Copiar Logs", compact = true) { copyLogs() }
        logs = label("", 12, Color.parseColor("#B6C6DE")).apply {
            typeface = Typeface.MONOSPACE
            setLineSpacing(0f, 1.25f)
            setPadding(dp(10), dp(10), dp(10), dp(10))
        }
        logScroll = ScrollView(this).apply {
            background = rounded(appBackground, dp(12), Color.parseColor("#1C2A42"))
            isFillViewport = true
            isFocusable = true
            isNestedScrollingEnabled = true
            addView(logs)
        }
        logPanel.addView(logScroll, LinearLayout.LayoutParams(-1, dp(190)).apply { topMargin = dp(10) })
        controls.addView(logPanel, LinearLayout.LayoutParams(-1, -2).apply { topMargin = dp(10) })

        // ── Configurações (WebView) ────────────────────────────────────────
        configuration = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            visibility = View.GONE
            background = gradientBg(
                intArrayOf(appBackground, Color.parseColor("#0B1524")),
                dp(0), orientation = GradientDrawable.Orientation.TOP_BOTTOM
            )
        }
        val configBar = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER_VERTICAL
            background = rounded(surface, 0, Color.TRANSPARENT)
            setPadding(dp(16), dp(10), dp(16), dp(10))
        }
        val configTitle = label("Configurações", 17, textForegroundColor).apply {
            setTypeface(null, Typeface.BOLD)
        }
        configBar.addView(configTitle, LinearLayout.LayoutParams(0, -2, 1f))
        closeConfig = button(configBar, "✕ Fechar", compact = true) { hideConfiguration() }
        (closeConfig.layoutParams as ViewGroup.MarginLayoutParams).apply { topMargin = 0; marginEnd = 0 }
        configuration.addView(configBar)
        web = WebView(this).apply {
            setBackgroundColor(appBackground)
            settings.javaScriptEnabled = true
            settings.domStorageEnabled = true
            settings.allowFileAccess = false
            settings.allowContentAccess = false
            settings.mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
            webViewClient = object : WebViewClient() {
                override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
                    val uri = request.url
                    return uri.scheme != "http" || uri.host != "127.0.0.1" || uri.port != 7000
                }
            }
        }
        configuration.addView(web, LinearLayout.LayoutParams(-1, 0, 1f))
        root.addView(configuration, LinearLayout.LayoutParams(-1, -1))
        setContentView(root)
        root.requestApplyInsets()
        render(null)
        toggle.requestFocus()
    }

    @Suppress("DEPRECATION")
    private fun applyInsets(root: View) {
        window.setSoftInputMode(WindowManager.LayoutParams.SOFT_INPUT_ADJUST_RESIZE)
        window.statusBarColor = Color.TRANSPARENT
        window.navigationBarColor = Color.TRANSPARENT
        if (Build.VERSION.SDK_INT >= 30) {
            window.setDecorFitsSystemWindows(false)
        } else {
            window.decorView.systemUiVisibility = View.SYSTEM_UI_FLAG_LAYOUT_STABLE or
                View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN or View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION
        }
        root.setOnApplyWindowInsetsListener { view, insets ->
            if (Build.VERSION.SDK_INT >= 30) {
                val safe = insets.getInsets(WindowInsets.Type.systemBars() or
                    WindowInsets.Type.displayCutout() or WindowInsets.Type.ime())
                view.setPadding(safe.left, safe.top, safe.right, safe.bottom)
                WindowInsets.CONSUMED
            } else {
                view.setPadding(insets.systemWindowInsetLeft, insets.systemWindowInsetTop,
                    insets.systemWindowInsetRight, insets.systemWindowInsetBottom)
                insets.consumeSystemWindowInsets()
            }
        }
    }

    private fun showConfiguration() {
        home.visibility = View.GONE
        configuration.visibility = View.VISIBLE
        if (!configLoaded) {
            web.loadUrl("$local/configure")
            configLoaded = true
        }
        closeConfig.requestFocus()
    }

    private fun hideConfiguration() {
        configuration.visibility = View.GONE
        home.visibility = View.VISIBLE
        if (config.isEnabled) config.requestFocus() else toggle.requestFocus()
    }

    @Suppress("DEPRECATION")
    override fun onBackPressed() {
        if (configuration.visibility == View.VISIBLE) hideConfiguration() else super.onBackPressed()
    }

    private fun toggleServer() {
        val intent = Intent(this, MuxBackgroundService::class.java)
        if (MuxBackgroundService.enabled) {
            stopService(intent)
        } else {
            launchError = null
            try {
                startForegroundService(intent)
            } catch (error: RuntimeException) {
                launchError = MuxBackgroundService.safeLog(error.message ?: error.javaClass.simpleName)
                render(null)
                return
            }
            if (Build.VERSION.SDK_INT >= 33 &&
                checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED &&
                !getPreferences(MODE_PRIVATE).getBoolean("notification-asked", false)) {
                getPreferences(MODE_PRIVATE).edit().putBoolean("notification-asked", true).apply()
                requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), 12)
            }
        }
        main.removeCallbacks(poll)
        main.post(poll)
    }

    private fun readServerJson(path: String): JSONObject {
        val c = URL("$local$path").openConnection(Proxy.NO_PROXY) as HttpURLConnection
        try {
            c.connectTimeout = 800
            c.readTimeout = 1000
            val status = c.responseCode
            check(status == 200) { "$path respondeu HTTP $status." }
            return JSONObject(c.inputStream.bufferedReader().use { it.readText() })
        } finally { c.disconnect() }
    }

    private data class EngineHealth(val online: Boolean, val links: JSONObject? = null, val detail: String? = null)

    private fun checkEngine(): EngineHealth {
        try {
            check(readServerJson("/manifest.json").optString("id") == "local.meustreammux") {
                "A porta 7000 respondeu com outro aplicativo."
            }
        } catch (error: Exception) {
            return EngineHealth(false, detail = MuxBackgroundService.safeLog(error.message ?: error.javaClass.simpleName))
        }
        return try {
            val data = readServerJson("/api/config")
            EngineHealth(true, data.optJSONObject("links"),
                if (data.optBoolean("ready")) null else "FFmpeg ou FFprobe indisponivel. Confira os logs.")
        } catch (error: Exception) {
            EngineHealth(true, detail = MuxBackgroundService.safeLog(error.message ?: error.javaClass.simpleName))
        }
    }

    private data class Connection(val wifi: Boolean, val ipv4: String?)

    private fun localConnection(): Connection {
        val manager = getSystemService(ConnectivityManager::class.java) ?: return Connection(false, null)
        var wifi = false
        var wifiIp: String? = null
        var ethernetIp: String? = null
        for (network in manager.allNetworks) {
            val caps = manager.getNetworkCapabilities(network) ?: continue
            val isWifi = caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)
            if (!isWifi && !caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)) continue
            wifi = wifi || isWifi
            val ip = manager.getLinkProperties(network)?.linkAddresses?.asSequence()
                ?.map { it.address }?.filterIsInstance<Inet4Address>()
                ?.firstOrNull { !it.isLoopbackAddress && !it.isLinkLocalAddress }?.hostAddress
            if (isWifi && wifiIp == null) wifiIp = ip
            if (!isWifi && ethernetIp == null) ethernetIp = ip
        }
        return Connection(wifi, wifiIp ?: ethernetIp)
    }

    private fun render(health: EngineHealth?, connection: Connection = Connection(false, null)) {
        val text = MuxBackgroundService.lastLogs().ifBlank { "Nenhum registro nesta sessão." }
        if (logs.text.toString() != text) {
            val follow = !logScroll.canScrollVertically(1)
            logs.text = text
            if (follow) logScroll.post {
                logScroll.scrollTo(0, (logs.height - logScroll.height).coerceAtLeast(0))
            }
        }
        val running = MuxBackgroundService.enabled
        val online = running && health?.online == true
        localLink = if (online) health?.links?.optString("local")?.takeIf { it.isNotEmpty() }
            ?: "$local/manifest.json" else null
        val configuredLan = if (online) health?.links?.optString("lan")?.takeIf { value ->
            val host = Uri.parse(value).host.orEmpty()
            host.isNotEmpty() && host != "localhost" && !host.startsWith("127.")
        } else null
        val localPath = localLink?.let { Uri.parse(it).encodedPath }
        lanLink = configuredLan ?: connection.ipv4?.takeIf { localPath != null }?.let { "http://$it:7000$localPath" }
        val detail = launchError ?: health?.detail
        val badge = when {
            online -> "Servidor Ativo • Porta 7000"
            running -> "Iniciando • Porta 7000"
            else -> "Parado"
        }
        if (status.text.toString() != badge || status.background == null) {
            status.text = badge
            status.setTextColor(if (online) Color.parseColor("#052E22") else Color.parseColor("#CCFBF1"))
            status.background = if (online) {
                rounded(Color.parseColor("#6EE7B7"), dp(999), Color.parseColor("#A7F3D0"))
            } else {
                rounded(Color.parseColor("#0F766E"), dp(999), Color.parseColor("#5EEAD4"))
            }
        }
        motor.text = when {
            online -> "● Motor & Porta 7000 · Ativo"
            running -> "◌ Motor & Porta 7000 · ${MuxBackgroundService.message}"
            MuxBackgroundService.message == "Servidor desligado" -> "○ Motor & Porta 7000 · Parado"
            else -> "○ Motor & Porta 7000 · Parado · ${MuxBackgroundService.message}"
        }
        if (detail != null) motor.append(" | $detail")
        motor.setTextColor(if (online && detail == null) mint else muted)
        val ip = connection.ipv4
        network.text = when {
            connection.wifi -> "● Wi-Fi conectado · IP local: ${ip ?: "indisponível"}"
            ip != null -> "● Ethernet · IP local: $ip"
            else -> "○ Wi-Fi desconectado · IP local indisponível"
        }
        network.setTextColor(if (ip != null) mint else muted)
        toggle.text = if (running) "Desligar Servidor" else "Ligar Servidor"
        copyHere.isEnabled = online
        copyLan.isEnabled = lanLink != null
        config.isEnabled = online
        if (!running && configLoaded) {
            if (configuration.visibility == View.VISIBLE) hideConfiguration()
            web.stopLoading()
            configLoaded = false
        }
    }

    private fun requestBatteryExemption() {
        val power = getSystemService(PowerManager::class.java)
        if (power.isIgnoringBatteryOptimizations(packageName)) {
            Toast.makeText(this, "O app já está dispensado da otimização.", Toast.LENGTH_SHORT).show()
            return
        }
        val intent = Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS, Uri.parse("package:$packageName"))
        try {
            startActivity(intent)
        } catch (_: ActivityNotFoundException) {
            try {
                startActivity(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS))
            } catch (_: ActivityNotFoundException) {
                Toast.makeText(this, "Este aparelho não disponibiliza essa opção.", Toast.LENGTH_LONG).show()
            }
        }
    }

    private fun copyLogs() {
        val value = MuxBackgroundService.lastLogs()
        if (value.isBlank()) {
            Toast.makeText(this, "Nenhum log para copiar", Toast.LENGTH_SHORT).show()
            return
        }
        getSystemService(ClipboardManager::class.java)
            .setPrimaryClip(ClipData.newPlainText("Logs MeuStreamMux", value))
        Toast.makeText(this, "Logs copiados", Toast.LENGTH_SHORT).show()
    }

    private fun copy(value: String?) {
        if (value == null) return
        getSystemService(ClipboardManager::class.java).setPrimaryClip(ClipData.newPlainText("Manifesto MeuStreamMux", value))
        Toast.makeText(this, "Link copiado", Toast.LENGTH_SHORT).show()
    }

    // ── Componentes visuais ────────────────────────────────────────────────

    private fun eyebrow(value: String) = label(value.uppercase(), 11, accent).apply {
        setTypeface(Typeface.create("sans-serif-medium", Typeface.NORMAL), Typeface.NORMAL)
        letterSpacing = 0.12f
        setPadding(0, 0, 0, dp(8))
    }

    private fun card(): LinearLayout = LinearLayout(this).apply {
        orientation = LinearLayout.VERTICAL
        background = gradientBg(
            intArrayOf(surfaceElevated, surface),
            dp(20), stroke = border, orientation = GradientDrawable.Orientation.TOP_BOTTOM
        )
        setPadding(dp(20), dp(18), dp(20), dp(18))
        elevation = dp(3).toFloat()
    }

    private fun label(value: String, size: Int, color: Int = textForegroundColor) = TextView(this).apply {
        text = value
        textSize = size.toFloat()
        setPadding(0, dp(3), 0, dp(3))
        setTextColor(color)
    }

    private fun rounded(color: Int, radius: Int, stroke: Int) = GradientDrawable().apply {
        setColor(color)
        cornerRadius = radius.toFloat()
        if (stroke != Color.TRANSPARENT) setStroke(dp(1), stroke)
    }

    private fun gradientBg(
        colors: IntArray, radius: Int, stroke: Int? = null,
        orientation: GradientDrawable.Orientation = GradientDrawable.Orientation.TL_BR
    ) = GradientDrawable(orientation, colors).apply {
        cornerRadius = radius.toFloat()
        if (stroke != null) setStroke(dp(1), stroke)
    }

    private fun button(
        parent: ViewGroup, value: String, primary: Boolean = false,
        compact: Boolean = false, action: () -> Unit
    ) = Button(this).apply {
        text = value
        isAllCaps = false
        isFocusable = true
        isFocusableInTouchMode = true
        typeface = Typeface.create("sans-serif-medium", Typeface.NORMAL)
        textSize = if (compact) 13f else if (primary) 16f else 15f
        letterSpacing = 0.01f
        minHeight = dp(if (compact) 40 else if (primary) 58 else 52)
        setPadding(dp(18), dp(12), dp(18), dp(12))
        val radius = if (compact) 12 else 16
        val selector = StateListDrawable().apply {
            addState(intArrayOf(-android.R.attr.state_enabled),
                rounded(Color.parseColor("#0A111E"), dp(radius), border))
            addState(intArrayOf(android.R.attr.state_pressed),
                if (primary) gradientBg(intArrayOf(Color.parseColor("#0F766E"), Color.parseColor("#0E7490")), dp(radius), stroke = accent)
                else rounded(Color.parseColor("#1E3A5F"), dp(radius), accent))
            addState(intArrayOf(android.R.attr.state_focused),
                if (primary) gradientBg(intArrayOf(Color.parseColor("#2DD4BF"), Color.parseColor("#38BDF8")), dp(radius), stroke = Color.WHITE)
                else rounded(surfaceElevated, dp(radius), accent).apply { setStroke(dp(2), accent) })
            addState(intArrayOf(),
                if (primary) gradientBg(intArrayOf(Color.parseColor("#14B8A6"), Color.parseColor("#0284C7")), dp(radius))
                else rounded(surfaceElevated, dp(radius), border))
        }
        background = RippleDrawable(
            ColorStateList.valueOf(Color.parseColor("#66FFFFFF")),
            selector, null
        )
        setTextColor(ColorStateList(
            arrayOf(intArrayOf(-android.R.attr.state_enabled), intArrayOf()),
            intArrayOf(muted, if (primary) Color.WHITE else textForegroundColor)
        ))
        elevation = if (primary) dp(4).toFloat() else dp(1).toFloat()
        setOnClickListener { action() }
        parent.addView(this, LinearLayout.LayoutParams(
            if (compact && parent is LinearLayout && parent.orientation == LinearLayout.HORIZONTAL) -2 else -1, -2
        ).apply { topMargin = if (compact && parent is LinearLayout && parent.orientation == LinearLayout.HORIZONTAL) 0 else dp(10) })
    }

    private fun dp(n: Int) = (n * resources.displayMetrics.density + .5f).toInt()

    override fun onStart() { super.onStart(); visible = true; main.post(poll) }
    override fun onStop() { visible = false; main.removeCallbacks(poll); super.onStop() }
    override fun onDestroy() { web.destroy(); io.shutdownNow(); super.onDestroy() }
}
