;(function () {
  const COLORS = {
    accent: '#0e3d7e',
    new: '#008a17',
    expansion: '#257de0',
    contraction: '#f2a600',
    churn: '#ec4647',
    grid: '#e7e9ec',
    ink: '#5b6470',
    surface: '#ffffff',
  }
  const HISTORY_POINTS = 300
  const SPARK_POINTS = 60
  const STALE_SECONDS = 6
  const LOADED_CUSTOMERS = 100000

  const $ = (id) => document.getElementById(id)
  const text = (id, value) => {
    $(id).textContent = value
  }

  let lastState = null
  let connectionLost = false
  let resetSeenAt = null
  let prices = []
  let points = []
  let sparks = { events: [], enriched: [], movements: [] }
  let rateEditing = false
  let errorTimer = null

  /* ---------- Requests ---------- */

  async function api(path, method = 'GET', body) {
    const response = await fetch(path, {
      method,
      credentials: 'same-origin',
      headers: body ? { 'Content-Type': 'application/json' } : {},
      body: body ? JSON.stringify(body) : undefined,
    })
    if (response.status === 401) {
      window.location.href = '/login'
      throw new Error('La sesión terminó')
    }
    const data = await response.json().catch(() => ({}))
    if (!response.ok) {
      const detail = data.detail
      throw new Error(
        typeof detail === 'string' ? detail : 'La solicitud falló'
      )
    }
    return data
  }

  function showError(message) {
    const box = $('control-error')
    box.textContent = message
    box.hidden = false
    clearTimeout(errorTimer)
    errorTimer = setTimeout(() => {
      box.hidden = true
    }, 8000)
  }

  async function act(path, body) {
    try {
      await api(path, 'POST', body)
      $('control-error').hidden = true
    } catch (error) {
      showError(error.message)
    }
  }

  /* ---------- Charts ---------- */

  Chart.defaults.font.family =
    "system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif"
  Chart.defaults.font.size = 12
  Chart.defaults.color = COLORS.ink
  Chart.defaults.animation = false
  Chart.defaults.plugins.tooltip.backgroundColor = '#191919'
  Chart.defaults.plugins.tooltip.padding = 10
  Chart.defaults.plugins.tooltip.cornerRadius = 8

  const yMoney = {
    grid: { color: COLORS.grid },
    border: { display: false },
    ticks: { callback: (value) => View.compact(value) },
  }
  const xClean = {
    grid: { display: false },
    border: { color: '#c2c2c2' },
  }

  const valueLabels = {
    id: 'valueLabels',
    afterDatasetsDraw(chart) {
      const { ctx } = chart
      ctx.save()
      ctx.font = "600 12px system-ui, 'Segoe UI', sans-serif"
      ctx.fillStyle = '#191919'
      ctx.textAlign = 'center'
      const meta = chart.getDatasetMeta(0)
      meta.data.forEach((bar, index) => {
        const value = chart.data.datasets[0].data[index]
        if (value === null || value === undefined) {
          return
        }
        const delta = (chart.deltas || [])[index]
        const hasDelta = delta !== null && delta !== undefined
        ctx.font = "600 12px system-ui, 'Segoe UI', sans-serif"
        ctx.fillStyle = '#191919'
        ctx.fillText(View.compact(value), bar.x, bar.y - (hasDelta ? 20 : 6))
        if (hasDelta) {
          ctx.font = "500 11.5px system-ui, 'Segoe UI', sans-serif"
          ctx.fillStyle = '#5b6470'
          ctx.fillText(`${View.signed(delta, 1)} %`, bar.x, bar.y - 6)
        }
      })
      ctx.restore()
    },
  }

  const mrrChart = new Chart($('chart-mrr'), {
    type: 'line',
    data: {
      labels: [],
      datasets: [
        {
          label: 'MRR total',
          data: [],
          borderColor: COLORS.accent,
          borderWidth: 2,
          pointRadius: 0,
          pointHoverRadius: 4,
          tension: 0.15,
          spanGaps: false,
        },
      ],
    },
    options: {
      maintainAspectRatio: false,
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: { display: false },
        tooltip: {
          callbacks: {
            label: (item) => `MRR: ${View.money(item.parsed.y)}`,
          },
        },
      },
      scales: {
        x: { ...xClean, ticks: { maxTicksLimit: 6, maxRotation: 0 } },
        y: {
          ...yMoney,
          grace: '5%',
          ticks: { callback: (value) => View.count(value) },
        },
      },
    },
  })

  const movementChart = new Chart($('chart-movements'), {
    type: 'bar',
    data: {
      labels: [],
      datasets: View.MOVEMENTS.map((type) => ({
        label: View.MOVEMENT_LABELS[type],
        data: [],
        backgroundColor: COLORS[type],
        borderColor: COLORS.surface,
        borderWidth: 2,
        borderRadius: 4,
        borderSkipped: false,
        maxBarThickness: 36,
      })),
    },
    options: {
      maintainAspectRatio: false,
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: {
          position: 'bottom',
          labels: {
            usePointStyle: true,
            pointStyle: 'rectRounded',
            boxWidth: 8,
          },
        },
        tooltip: {
          callbacks: {
            label: (item) =>
              `${item.dataset.label}: ${View.money(item.parsed.y)}`,
          },
        },
      },
      scales: {
        x: {
          ...xClean,
          stacked: true,
          ticks: { maxRotation: 0, autoSkip: true, maxTicksLimit: 3 },
        },
        y: { ...yMoney, stacked: true },
      },
    },
  })

  function barChart(canvasId) {
    return new Chart($(canvasId), {
      type: 'bar',
      data: {
        labels: [],
        datasets: [
          {
            data: [],
            backgroundColor: COLORS.accent,
            borderRadius: 4,
            borderSkipped: 'bottom',
            maxBarThickness: 64,
          },
        ],
      },
      options: {
        maintainAspectRatio: false,
        layout: { padding: { top: 32 } },
        plugins: {
          legend: { display: false },
          tooltip: {
            callbacks: { label: (item) => `MRR: ${View.money(item.parsed.y)}` },
          },
        },
        scales: {
          x: xClean,
          y: { ...yMoney, beginAtZero: true },
        },
      },
      plugins: [valueLabels],
    })
  }

  const countryChart = barChart('chart-country')
  const planChart = barChart('chart-plan')

  function sparkChart(canvasId) {
    return new Chart($(canvasId), {
      type: 'line',
      data: {
        labels: [],
        datasets: [
          {
            data: [],
            borderColor: COLORS.accent,
            borderWidth: 1.5,
            pointRadius: 0,
            tension: 0.2,
            fill: true,
            backgroundColor: 'rgba(14, 61, 126, 0.08)',
          },
        ],
      },
      options: {
        maintainAspectRatio: false,
        events: [],
        plugins: { legend: { display: false }, tooltip: { enabled: false } },
        scales: {
          x: { display: false },
          y: { display: false, beginAtZero: true },
        },
      },
    })
  }

  const sparkCharts = {
    events: sparkChart('spark-events'),
    enriched: sparkChart('spark-enriched'),
    movements: sparkChart('spark-movements'),
  }
  const KPI_SERIES = {
    mrr: 'mrr_total',
    active: 'active_customers',
    arpa: 'arpa',
    nrr: 'nrr',
    churn: 'customer_churn',
    quick: 'quick_ratio',
  }
  const kpiCharts = {}
  Object.keys(KPI_SERIES).forEach((name) => {
    kpiCharts[name] = sparkChart(`spark-${name}`)
    kpiCharts[name].options.scales.y.beginAtZero = false
    kpiCharts[name].options.scales.y.display = false
    kpiCharts[name].options.spanGaps = false
  })

  /* ---------- Rendering ---------- */

  function setChip(id, tone, label) {
    const chip = $(id)
    chip.dataset.tone = tone
    chip.querySelector('.chip-text').textContent = label
  }

  function setTone(id, tone) {
    $(id).dataset.tone = tone
  }

  function renderTop(state) {
    const age = connectionLost ? null : state.age_seconds
    const fresh = View.freshness(age)
    setChip(
      'chip-fresh',
      connectionLost ? 'critical' : fresh.tone,
      connectionLost ? 'Sin conexión' : fresh.label
    )
  }

  function renderBanner(state) {
    const banner = $('banner')
    let message = null
    let tone = 'warning'
    if (connectionLost) {
      message = 'Se perdió la conexión con el servidor. Reintentando…'
      tone = 'critical'
    } else if (state.reset && state.reset.running) {
      message = null
    } else if (state.flink && state.flink.state === 'UNREACHABLE') {
      message = 'Flink no responde.'
      tone = 'critical'
    } else if (
      state.flink &&
      state.flink.state &&
      state.flink.state !== 'RUNNING'
    ) {
      message =
        'Flink se está recuperando. Las métricas continúan solas cuando vuelva.'
    } else if (
      state.age_seconds !== null &&
      state.age_seconds > STALE_SECONDS
    ) {
      message = `Sin datos nuevos desde hace ${Math.round(state.age_seconds)} s.`
    }
    banner.hidden = message === null
    if (message) {
      banner.textContent = message
      banner.dataset.tone = tone
    }
  }

  function renderNotice(state) {
    const notice = $('notice')
    const resetting = Boolean(state.reset && state.reset.running)
    const info = resetting ? null : View.autoPause(state.generator)
    notice.hidden = info === null
    if (!info) {
      return
    }
    text('notice-text', info.text)
    $('notice-actions').hidden = info.kind !== 'warning'
    if (info.continueLabel) {
      text('notice-continue', info.continueLabel)
    }
  }

  function renderGenerator(state) {
    const generator = state.generator
    const resetting = state.reset && state.reset.running
    let tone = 'neutral'
    let label = 'Generador: sin datos'
    if (resetting) {
      tone = 'warning'
      label = 'Generador: reiniciando'
    } else if (generator && generator.state === 'running') {
      tone = 'good'
      label = `Generador: en marcha, ${View.count(generator.rate)} /s`
    } else if (generator && generator.state === 'paused') {
      label = 'Generador: en pausa'
    }
    setChip('chip-generator', tone, label)
    ;['start', 'pause', 'reset', 'crash'].forEach((id) => {
      $(id).disabled = Boolean(resetting)
    })
    if (!resetting && generator) {
      $('start').disabled = generator.state === 'running'
      $('pause').disabled = generator.state === 'paused'
    }
    if (generator) {
      if (!rateEditing) {
        $('rate').value = generator.rate
        text('rate-value', View.count(generator.rate))
      }
      document.querySelectorAll('#presets button').forEach((button) => {
        button.dataset.current = String(
          Number(button.dataset.rate) === generator.rate
        )
      })
    }
    renderScenario(state, 'scenario-churn', 'hint-churn', 'churn-spike-mexico')
    renderScenario(
      state,
      'scenario-upgrade',
      'hint-upgrade',
      'upgrade-campaign-colombia'
    )
  }

  function renderScenario(state, buttonId, hintId, name) {
    const info = View.scenarioInfo(state.generator, name)
    const button = $(buttonId)
    button.dataset.active = String(info.active)
    button.disabled = Boolean(state.reset && state.reset.running)
    const hint = $(hintId)
    let message = `${info.countryName}: ${View.count(info.customers)} clientes activos`
    let tone = ''
    if (info.active) {
      message = `En curso: quedan ${info.secondsLeft} s. ${message}.`
    }
    if (info.limited) {
      message = `A esta velocidad los clientes de ${info.countryName} se agotan antes de los 60 s, así que ${
        info.type === 'churn'
          ? 'el churn baja del 80 % cuando ya no queden clientes que cancelar.'
          : 'los upgrades bajan del 80 % cuando ya no queden clientes que puedan subir.'
      }`
      tone = 'warning'
    }
    hint.textContent = message
    hint.dataset.tone = tone
  }

  function renderMetrics(state) {
    const metrics = state.metrics
    const empty = !metrics
    const value = (key) => (empty ? null : metrics[key])
    text('kpi-mrr', View.money(value('mrr_total')))
    text(
      'kpi-mrr-note',
      empty
        ? ''
        : `Inicial: ${View.money(metrics.initial_mrr)} (${View.signed(
            ((metrics.mrr_total - metrics.initial_mrr) / metrics.initial_mrr) *
              100,
            2
          )} %)`
    )
    text(
      'kpi-active',
      View.count(empty ? null : metrics.active_customers.total)
    )
    text(
      'kpi-active-note',
      empty ? '' : `Base inicial: ${View.count(metrics.initial_customers)}`
    )
    text('kpi-arpa', View.money(value('arpa'), 2))
    text('kpi-nrr', View.percent(value('nrr'), 2))
    text('kpi-churn', View.percent(value('customer_churn'), 2))
    text(
      'kpi-churn-note',
      empty
        ? ''
        : `${View.count(
            Math.round(metrics.customer_churn * 100000)
          )} de 100.000 cancelaron`
    )
    text('kpi-quick', View.ratio(value('quick_ratio')))
    if (empty) {
      return
    }
    const series = View.movementChart(metrics.movements)
    movementChart.data.labels = series.labels
    series.series.forEach((entry, index) => {
      movementChart.data.datasets[index].data = entry.values
    })
    movementChart.update('none')
    const totals = View.movementTotals(metrics.movements.slice(-6))
    text(
      'movement-totals',
      `Últimos 60 s: nuevos ${View.compact(totals.new)}, expansión ${View.compact(
        totals.expansion
      )}, contracción ${View.compact(totals.contraction)}, churn ${View.compact(
        totals.churn
      )}`
    )
    const country = View.barChart(metrics.mrr_country, View.COUNTRIES)
    countryChart.data.labels = country.labels
    countryChart.data.datasets[0].data = country.values
    countryChart.update('none')
    const plan = View.barChart(metrics.mrr_plan, View.PLANS)
    planChart.data.labels = plan.labels
    planChart.data.datasets[0].data = plan.values
    planChart.update('none')
  }

  function pointFromState(state) {
    const fresh =
      state.metrics &&
      state.age_seconds !== null &&
      state.age_seconds <= STALE_SECONDS
    const loaded = fresh && state.metrics.initial_customers >= LOADED_CUSTOMERS
    const metrics = loaded ? state.metrics : null
    return {
      timestamp: state.timestamp,
      mrr_total: metrics ? metrics.mrr_total : null,
      active_customers: metrics ? metrics.active_customers.total : null,
      arpa: metrics ? metrics.arpa : null,
      nrr: metrics ? metrics.nrr : null,
      customer_churn: metrics ? metrics.customer_churn : null,
      quick_ratio: metrics ? metrics.quick_ratio : null,
      mrr_country: metrics ? metrics.mrr_country : null,
      mrr_plan: metrics ? metrics.mrr_plan : null,
    }
  }

  function variation(key, current) {
    const first = points.find((point) => point[key])
    if (!first || !current) {
      return {}
    }
    return Object.fromEntries(
      Object.keys(current).map((name) => {
        const old = first[key][name]
        return [name, old ? ((current[name] - old) / old) * 100 : null]
      })
    )
  }

  function pushPoint(state) {
    if (state.reset && state.reset.running) {
      points = []
      sparks = { events: [], enriched: [], movements: [] }
    } else {
      points.push(pointFromState(state))
      points = View.trim(points, HISTORY_POINTS)
      const rates = state.pipeline ? state.pipeline.events_per_second : null
      if (rates) {
        sparks.events.push(rates.membership_events)
        sparks.enriched.push(rates.membership_events_enriched)
        sparks.movements.push(rates.mrr_movements)
        Object.keys(sparks).forEach((key) => {
          sparks[key] = View.trim(sparks[key], SPARK_POINTS)
        })
      }
    }
    drawPoints(state)
  }

  function drawPoints(state) {
    mrrChart.data.labels = points.map((point) => View.clock(point.timestamp))
    mrrChart.data.datasets[0].data = points.map((point) => point.mrr_total)
    mrrChart.update('none')
    Object.entries(KPI_SERIES).forEach(([name, key]) => {
      const chart = kpiCharts[name]
      chart.data.labels = points.map((_, index) => index)
      chart.data.datasets[0].data = points.map((point) => point[key])
      chart.update('none')
    })
    Object.keys(sparkCharts).forEach((key) => {
      sparkCharts[key].data.labels = sparks[key].map((_, index) => index)
      sparkCharts[key].data.datasets[0].data = sparks[key]
      sparkCharts[key].update('none')
    })
    const metrics = state && state.metrics
    if (metrics) {
      countryChart.deltas = View.barChart(
        variation('mrr_country', metrics.mrr_country),
        View.COUNTRIES
      ).values
      planChart.deltas = View.barChart(
        variation('mrr_plan', metrics.mrr_plan),
        View.PLANS
      ).values
      countryChart.update('none')
      planChart.update('none')
    }
  }

  function renderPipeline(state) {
    const rates = state.pipeline ? state.pipeline.events_per_second : null
    text('rate-events', View.perSecond(rates && rates.membership_events))
    text(
      'rate-enriched',
      View.perSecond(rates && rates.membership_events_enriched)
    )
    text('rate-movements', View.perSecond(rates && rates.mrr_movements))
    const job = View.flinkStatus(state.flink, state.reset)
    text('job-state', job.label)
    text(
      'job-note',
      state.flink && state.flink.state
        ? `${View.icon(job.tone)} ${state.flink.state}`
        : ''
    )
    setTone('kpi-job', job.tone)
    const lag = View.lagStatus(state.flink)
    text('lag-value', lag.value)
    text('lag-note', `${View.icon(lag.tone)} ${lag.note}`)
    setTone('kpi-lag', lag.tone)
    const latency = View.latencyStatus(
      state.pipeline ? state.pipeline.latency_seconds : null
    )
    text('latency-value', latency.value)
    text('latency-note', `${View.icon(latency.tone)} ${latency.note}`)
    setTone('kpi-latency', latency.tone)
    const metrics = state.metrics
    text('received', View.count(metrics ? metrics.events_received : null))
    text('received-note', 'Desde el último reinicio')
    text(
      'duplicates',
      View.count(metrics ? metrics.duplicates_discarded : null)
    )
    text(
      'duplicates-note',
      metrics && metrics.events_received
        ? `${View.percent(
            metrics.duplicates_discarded / metrics.events_received,
            2
          )} de los recibidos`
        : ''
    )
  }

  function renderOverlay(state) {
    const overlay = $('overlay')
    const running = Boolean(state.reset && state.reset.running)
    if (running && resetSeenAt === null) {
      resetSeenAt = Date.now()
    }
    if (!running) {
      if (resetSeenAt !== null) {
        text('price-message', '')
        loadPrices()
        if (state.reset && state.reset.error) {
          showError(`Reiniciar falló: ${state.reset.error}`)
        }
      }
      resetSeenAt = null
    }
    overlay.hidden = !running
    if (!running) {
      return
    }
    text('overlay-phase', View.resetPhase(state.reset))
    const elapsed = Math.round((Date.now() - resetSeenAt) / 1000)
    text('overlay-time', `${elapsed} s`)
    const phases = Object.keys(View.PHASES)
    const index = Math.max(phases.indexOf(state.reset.phase), 0)
    $('overlay-bar').style.width = `${((index + 1) / phases.length) * 100}%`
  }

  function render(state) {
    lastState = state
    renderTop(state)
    renderBanner(state)
    renderNotice(state)
    renderGenerator(state)
    renderMetrics(state)
    renderPipeline(state)
    renderOverlay(state)
    pushPoint(state)
  }

  /* ---------- Verification ---------- */

  async function refreshVerification() {
    let data = null
    try {
      data = await api('/api/verification')
    } catch (error) {
      data = null
    }
    const view = View.verification(data)
    setTone('kpi-difference', view.tone)
    if (!data) {
      text('v-dashboard', '—')
      text('v-stored', '—')
      text('v-difference', '—')
      text('v-status', `${View.icon(view.tone)} ${view.label}`)
      return
    }
    text('v-dashboard', View.money(data.dashboard_mrr, 2))
    text('v-stored', view.ready ? View.money(data.stored_mrr, 2) : '—')
    text(
      'v-stored-note',
      view.ready
        ? `MRR inicial + suma de ${View.count(data.stored_rows)} mensajes guardados`
        : data.generator_paused
          ? `${View.count(data.stored_rows)} de ${View.count(
              data.emitted_rows
            )} mensajes de Flink guardados`
          : `${View.count(data.stored_rows)} mensajes guardados`
    )
    text(
      'v-difference',
      view.ready ? View.signed(Number(data.difference), 2) : '—'
    )
    text('v-status', `${View.icon(view.tone)} ${view.label}`)
  }

  /* ---------- Prices ---------- */

  function fillPriceForm() {
    const plan = $('price-plan')
    const country = $('price-country')
    if (!plan.options.length) {
      Object.entries(View.PLANS).forEach(([id, name]) =>
        plan.add(new Option(name, id))
      )
      Object.entries(View.COUNTRIES).forEach(([id, name]) =>
        country.add(new Option(name, id))
      )
      plan.value = 'pro'
    }
    const row = prices.find(
      (item) => item.plan_id === plan.value && item.country === country.value
    )
    text('price-currency', row ? `(${row.currency})` : '')
    text(
      'price-current',
      row ? `Precio actual: ${View.count(row.price)} ${row.currency}` : ''
    )
  }

  async function loadPrices() {
    try {
      prices = await api('/api/prices')
    } catch (error) {
      prices = []
    }
    fillPriceForm()
  }

  /* ---------- Events ---------- */

  $('start').addEventListener('click', () => act('/api/start'))
  $('pause').addEventListener('click', () => act('/api/pause'))
  $('reset').addEventListener('click', () => act('/api/reset'))
  $('crash').addEventListener('click', () => act('/api/flink/crash'))
  $('notice-continue').addEventListener('click', () => act('/api/extend'))
  $('notice-reset').addEventListener('click', () => act('/api/reset'))
  document
    .querySelectorAll('.scenario')
    .forEach((button) =>
      button.addEventListener('click', () =>
        act(`/api/scenario/${button.dataset.scenario}`)
      )
    )

  const rateInput = $('rate')
  rateInput.addEventListener('input', () => {
    rateEditing = true
    text('rate-value', View.count(Number(rateInput.value)))
  })
  rateInput.addEventListener('change', async () => {
    await act('/api/rate', { rate: Number(rateInput.value) })
    rateEditing = false
  })
  document.querySelectorAll('#presets button').forEach((button) =>
    button.addEventListener('click', () => {
      rateInput.value = button.dataset.rate
      text('rate-value', View.count(Number(button.dataset.rate)))
      act('/api/rate', { rate: Number(button.dataset.rate) })
    })
  )

  $('price-plan').addEventListener('change', fillPriceForm)
  $('price-country').addEventListener('change', fillPriceForm)
  $('price-form').addEventListener('submit', async (event) => {
    event.preventDefault()
    const message = $('price-message')
    const planId = $('price-plan').value
    const country = $('price-country').value
    try {
      const row = await api('/api/price', 'POST', {
        plan_id: planId,
        country,
        price: Number($('price-value').value),
      })
      message.dataset.tone = 'good'
      message.textContent = `Listo: ${View.PLANS[planId]} en ${View.COUNTRIES[country]} ahora cuesta ${View.count(row.price)} ${row.currency}. Aplica a los eventos siguientes.`
      $('price-value').value = ''
      await loadPrices()
    } catch (error) {
      message.dataset.tone = 'warning'
      message.textContent = error.message
    }
  })

  $('logout').addEventListener('click', async () => {
    await fetch('/api/logout', { method: 'POST', credentials: 'same-origin' })
    window.location.href = '/login'
  })

  /* ---------- Start ---------- */

  async function preloadHistory() {
    try {
      const history = await api('/api/history')
      points = View.trim(
        history.map((point) => ({
          timestamp: point.timestamp,
          mrr_total: point.mrr_total,
          active_customers: point.active_customers,
          arpa: point.arpa,
          nrr: point.nrr,
          customer_churn: point.customer_churn,
          quick_ratio: point.quick_ratio,
          mrr_country: point.mrr_country,
          mrr_plan: point.mrr_plan,
        })),
        HISTORY_POINTS
      )
    } catch (error) {
      points = []
    }
  }

  async function start() {
    await Promise.all([loadPrices(), preloadHistory()])
    const source = new EventSource('/api/stream')
    source.addEventListener('state', (event) => {
      connectionLost = false
      render(JSON.parse(event.data))
    })
    source.onerror = () => {
      connectionLost = true
      if (lastState) {
        render(lastState)
      }
    }
    refreshVerification()
    setInterval(refreshVerification, 2000)
    setInterval(() => {
      if (lastState && lastState.reset && lastState.reset.running) {
        renderOverlay(lastState)
      }
    }, 1000)
  }

  start()
})()
