;(function (root, factory) {
  if (typeof module === 'object' && module.exports) {
    module.exports = factory()
  } else {
    root.View = factory()
  }
})(typeof self !== 'undefined' ? self : this, function () {
  const LOCALE = 'es-CO'
  const LATENCY_LIMIT_SECONDS = 5
  const COUNTRIES = { MX: 'México', CO: 'Colombia', DO: 'Rep. Dominicana' }
  const PLANS = {
    emprendedor: 'Emprendedor',
    pyme: 'Pyme',
    pro: 'Pro',
    plus: 'Plus',
  }
  const MOVEMENTS = ['new', 'expansion', 'contraction', 'churn']
  const MOVEMENT_LABELS = {
    new: 'Nuevos',
    expansion: 'Expansión',
    contraction: 'Contracción',
    churn: 'Churn',
  }
  const SCENARIOS = {
    'churn-spike-mexico': 'MX',
    'upgrade-campaign-colombia': 'CO',
  }
  const PHASES = {
    'pausing the generator': 'Pausando el generador',
    'stopping Flink': 'Deteniendo Flink',
    'clearing the topics': 'Vaciando los tópicos de Kafka',
    'restoring the prices': 'Restaurando precios y tasas',
    'emptying the verification': 'Vaciando la verificación',
    'loading the customers': 'Cargando los 100.000 clientes',
    'starting Flink': 'Arrancando Flink',
  }
  const EMPTY = '—'

  function format(value, options) {
    if (value === null || value === undefined || Number.isNaN(value)) {
      return EMPTY
    }
    return new Intl.NumberFormat(LOCALE, options).format(value)
  }

  function money(value, digits = 0) {
    return format(value, {
      style: 'currency',
      currency: 'USD',
      currencyDisplay: 'code',
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    }).replace(/ /g, ' ')
  }

  function count(value) {
    return format(value, { maximumFractionDigits: 0 })
  }

  function decimal(value, digits = 1) {
    return format(value, {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    })
  }

  function compact(value) {
    return format(value, { notation: 'compact', maximumFractionDigits: 1 })
  }

  function percent(value, digits = 2) {
    if (value === null || value === undefined) {
      return EMPTY
    }
    return `${decimal(value * 100, digits)} %`
  }

  function ratio(value) {
    return value === null || value === undefined ? EMPTY : decimal(value, 2)
  }

  function seconds(value) {
    return value === null || value === undefined
      ? EMPTY
      : `${decimal(value, 1)} s`
  }

  function perSecond(value) {
    return value === null || value === undefined
      ? EMPTY
      : `${format(value, { maximumFractionDigits: 0 })} /s`
  }

  function signed(value, digits = 2) {
    if (value === null || value === undefined) {
      return EMPTY
    }
    const text = decimal(Math.abs(value), digits)
    if (value === 0) {
      return text
    }
    return `${value > 0 ? '+' : '−'}${text}`
  }

  function clock(epochSeconds) {
    const date = new Date(epochSeconds * 1000)
    return [date.getHours(), date.getMinutes(), date.getSeconds()]
      .map((part) => String(part).padStart(2, '0'))
      .join(':')
  }

  function flinkStatus(flink, reset) {
    if (reset && reset.running) {
      return { tone: 'warning', label: 'Reiniciando' }
    }
    switch (flink && flink.state) {
      case 'RUNNING':
        return { tone: 'good', label: 'En marcha' }
      case 'NO JOB':
        return { tone: 'warning', label: 'Recuperándose' }
      case 'UNREACHABLE':
        return { tone: 'critical', label: 'Sin respuesta' }
      case null:
      case undefined:
        return { tone: 'neutral', label: 'Sin datos' }
      default:
        return { tone: 'warning', label: 'Recuperándose' }
    }
  }

  function lagStatus(flink) {
    if (!flink || flink.lag_events === null || flink.lag_events === undefined) {
      return { tone: 'neutral', value: EMPTY, note: 'Sin datos' }
    }
    const events = `${count(flink.lag_events)} eventos`
    if (flink.lag_seconds === null || flink.lag_seconds === undefined) {
      return { tone: 'neutral', value: events, note: 'Sin tráfico' }
    }
    let tone = 'good'
    if (flink.lag_seconds > 15) {
      tone = 'critical'
    } else if (flink.lag_seconds > LATENCY_LIMIT_SECONDS) {
      tone = 'warning'
    }
    return { tone, value: seconds(flink.lag_seconds), note: events }
  }

  function latencyStatus(value) {
    if (value === null || value === undefined) {
      return { tone: 'neutral', value: EMPTY, note: 'Límite: 5 s' }
    }
    const within = value <= LATENCY_LIMIT_SECONDS
    return {
      tone: within ? 'good' : 'critical',
      value: seconds(value),
      note: within ? 'Dentro del límite de 5 s' : 'Sobre el límite de 5 s',
    }
  }

  function freshness(age) {
    if (age === null || age === undefined) {
      return { tone: 'neutral', label: 'Sin datos' }
    }
    if (age < 3) {
      return { tone: 'good', label: 'En vivo' }
    }
    return {
      tone: age < 6 ? 'warning' : 'critical',
      label: `Sin actualizar hace ${decimal(age, 0)} s`,
    }
  }

  function scenarioInfo(generator, name) {
    const country = SCENARIOS[name]
    const customers =
      generator && generator.active_customers
        ? generator.active_customers[country]
        : null
    const active = ((generator && generator.scenarios) || []).find(
      (scenario) => scenario.name === name
    )
    return {
      country,
      type: name.startsWith('churn') ? 'churn' : 'upgrade',
      countryName: COUNTRIES[country],
      customers,
      active: Boolean(active),
      secondsLeft: active ? Math.ceil(active.seconds_left) : 0,
      limited: Boolean(active && active.limited),
    }
  }

  function resetPhase(reset) {
    if (!reset || !reset.running) {
      return null
    }
    return PHASES[reset.phase] || 'Reiniciando'
  }

  function movementChart(movements) {
    const windows = (movements || []).slice(-6)
    return {
      labels: windows.map((window) =>
        clock(Date.parse(window.window_start) / 1000)
      ),
      series: MOVEMENTS.map((type) => ({
        type,
        label: MOVEMENT_LABELS[type],
        values: windows.map((window) => window[type]),
      })),
    }
  }

  function barChart(values, names) {
    const keys = Object.keys(names)
    return {
      labels: keys.map((key) => names[key]),
      values: keys.map((key) => (values ? values[key] : null)),
    }
  }

  function movementTotals(movements) {
    const windows = movements || []
    return MOVEMENTS.reduce((totals, type) => {
      totals[type] = windows.reduce((sum, window) => sum + window[type], 0)
      return totals
    }, {})
  }

  function verification(data) {
    if (!data) {
      return { ready: false, tone: 'neutral', label: 'Sin datos' }
    }
    if (!data.paused) {
      return {
        ready: false,
        tone: 'warning',
        label: data.generator_paused
          ? `Esperando a Flink y al verificador: ${count(data.stored_rows)} de ${count(
              data.emitted_rows
            )} mensajes guardados`
          : 'Pausa el generador para comparar',
      }
    }
    const zero = Number(data.difference) === 0
    return {
      ready: true,
      tone: zero ? 'good' : 'critical',
      label: zero ? 'Coinciden' : 'No coinciden',
    }
  }

  function icon(tone) {
    return { good: '✓', warning: '!', critical: '✕' }[tone] || '·'
  }

  function clockMinutes(totalSeconds) {
    const seconds = Math.max(Math.round(totalSeconds), 0)
    return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`
  }

  function autoPause(generator) {
    if (!generator) {
      return null
    }
    const warnMinutes = Math.round(generator.warn_after_seconds / 60)
    const pauseMinutes = Math.round(generator.pause_after_seconds / 60)
    if (generator.state === 'paused' && generator.auto_paused) {
      return {
        kind: 'paused',
        text: `El generador se pausó solo tras ${pauseMinutes} minutos corriendo sin parar, para proteger el disco. Pulsa Iniciar para seguir o Reiniciar para volver al estado inicial.`,
      }
    }
    const running =
      generator.state === 'running' &&
      generator.run_seconds !== null &&
      generator.run_seconds !== undefined
    if (running && generator.run_seconds >= generator.warn_after_seconds) {
      const left = generator.pause_after_seconds - generator.run_seconds
      return {
        kind: 'warning',
        secondsLeft: left,
        text: `El generador lleva ${warnMinutes} minutos corriendo sin parar y se pausará solo en ${clockMinutes(left)} para proteger el disco.`,
        continueLabel: `Continuar otros ${warnMinutes} minutos`,
      }
    }
    return null
  }

  function trim(points, limit) {
    return points.length > limit ? points.slice(points.length - limit) : points
  }

  return {
    LATENCY_LIMIT_SECONDS,
    COUNTRIES,
    PLANS,
    MOVEMENTS,
    MOVEMENT_LABELS,
    SCENARIOS,
    PHASES,
    money,
    compact,
    count,
    decimal,
    percent,
    ratio,
    seconds,
    perSecond,
    signed,
    clock,
    flinkStatus,
    lagStatus,
    latencyStatus,
    freshness,
    scenarioInfo,
    resetPhase,
    movementChart,
    barChart,
    movementTotals,
    verification,
    autoPause,
    clockMinutes,
    icon,
    trim,
  }
})
