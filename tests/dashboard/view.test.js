const test = require('node:test')
const assert = require('node:assert/strict')
const View = require('../../src/backend/static/view.js')

test('the job is shown as running, recovering or unreachable with its tone', () => {
  assert.deepEqual(View.flinkStatus({ state: 'RUNNING' }, { running: false }), {
    tone: 'good',
    label: 'En marcha',
  })
  assert.equal(
    View.flinkStatus({ state: 'NO JOB' }, null).label,
    'Recuperándose'
  )
  assert.equal(View.flinkStatus({ state: 'RESTARTING' }, null).tone, 'warning')
  assert.equal(
    View.flinkStatus({ state: 'UNREACHABLE' }, null).tone,
    'critical'
  )
  assert.equal(View.flinkStatus(null, null).tone, 'neutral')
})

test('a reset in progress wins over the state of the job', () => {
  const status = View.flinkStatus({ state: 'RUNNING' }, { running: true })
  assert.equal(status.label, 'Reiniciando')
})

test('the lag turns warning above 5 seconds and critical above 15', () => {
  const lag = (seconds) =>
    View.lagStatus({ lag_events: 100, lag_seconds: seconds }).tone
  assert.equal(lag(0.4), 'good')
  assert.equal(lag(5), 'good')
  assert.equal(lag(5.1), 'warning')
  assert.equal(lag(15.1), 'critical')
  assert.equal(View.lagStatus({ lag_events: null }).tone, 'neutral')
  assert.equal(
    View.lagStatus({ lag_events: 10, lag_seconds: null }).note,
    'Sin tráfico'
  )
})

test('the latency is good within the 5 seconds of the requirements and critical above', () => {
  assert.equal(View.latencyStatus(1.8).tone, 'good')
  assert.equal(View.latencyStatus(5).tone, 'good')
  assert.equal(View.latencyStatus(5.01).tone, 'critical')
  assert.equal(View.latencyStatus(null).value, '—')
})

test('the freshness says live while it flows and counts when it stops', () => {
  assert.equal(View.freshness(0.5).label, 'En vivo')
  assert.equal(View.freshness(9).label, 'Sin actualizar hace 9 s')
  assert.equal(View.freshness(0.5).tone, 'good')
  assert.equal(View.freshness(4).tone, 'warning')
  assert.equal(View.freshness(9).tone, 'critical')
  assert.equal(View.freshness(null).tone, 'neutral')
})

test('the formats use Spanish separators and dash for missing values', () => {
  assert.equal(View.count(100000), '100.000')
  assert.equal(View.money(4625000), 'USD 4.625.000')
  assert.equal(View.money(46.25, 2), 'USD 46,25')
  assert.equal(View.percent(1), '100,00 %')
  assert.equal(View.percent(0.0123), '1,23 %')
  assert.equal(View.ratio(null), '—')
  assert.equal(View.ratio(1.6449), '1,64')
  assert.equal(View.count(null), '—')
  assert.equal(View.perSecond(3000.4), '3.000 /s')
})

test('a signed number shows its sign and zero has none', () => {
  assert.equal(View.signed(1.5, 1), '+1,5')
  assert.equal(View.signed(-0.2, 1), '−0,2')
  assert.equal(View.signed(0, 2), '0,00')
})

test('a scenario is active, limited and has the customers of its country', () => {
  const generator = {
    active_customers: { MX: 45000, CO: 35000, DO: 20000 },
    scenarios: [
      { name: 'churn-spike-mexico', seconds_left: 41.2, limited: true },
    ],
  }
  const churn = View.scenarioInfo(generator, 'churn-spike-mexico')
  assert.equal(churn.active, true)
  assert.equal(churn.limited, true)
  assert.equal(churn.secondsLeft, 42)
  assert.equal(churn.customers, 45000)
  assert.equal(churn.type, 'churn')
  const upgrade = View.scenarioInfo(generator, 'upgrade-campaign-colombia')
  assert.equal(upgrade.active, false)
  assert.equal(upgrade.limited, false)
  assert.equal(upgrade.customers, 35000)
  assert.equal(upgrade.type, 'upgrade')
})

test('the movement chart keeps the last six windows in order with the four types', () => {
  const movements = Array.from({ length: 8 }, (_, index) => ({
    window_start: new Date(
      Date.UTC(2026, 0, 15, 10, 0, index * 10)
    ).toISOString(),
    new: index,
    expansion: index * 2,
    contraction: -index,
    churn: -index * 3,
  }))
  const chart = View.movementChart(movements)
  assert.equal(chart.labels.length, 6)
  assert.deepEqual(
    chart.series.map((entry) => entry.type),
    ['new', 'expansion', 'contraction', 'churn']
  )
  assert.deepEqual(chart.series[0].values, [2, 3, 4, 5, 6, 7])
  assert.deepEqual(chart.series[3].values, [-6, -9, -12, -15, -18, -21])
})

test('the bar chart follows the order of the names and tolerates missing values', () => {
  const chart = View.barChart({ CO: 2, MX: 1 }, View.COUNTRIES)
  assert.deepEqual(chart.labels, ['México', 'Colombia', 'Rep. Dominicana'])
  assert.deepEqual(chart.values, [1, 2, undefined])
  assert.deepEqual(View.barChart(null, View.PLANS).values, [
    null,
    null,
    null,
    null,
  ])
})

test('the verification waits, matches or does not match', () => {
  assert.equal(View.verification(null).tone, 'neutral')
  const running = View.verification({ paused: false, generator_paused: false })
  assert.equal(running.ready, false)
  assert.match(running.label, /Pausa el generador/)
  const behind = View.verification({
    paused: false,
    generator_paused: true,
    stored_rows: 7,
    emitted_rows: 1000,
  })
  assert.match(behind.label, /7 de 1\.000 mensajes guardados/)
  const ok = View.verification({ paused: true, difference: '0.00' })
  assert.deepEqual([ok.ready, ok.tone, ok.label], [true, 'good', 'Coinciden'])
  const bad = View.verification({ paused: true, difference: '0.50' })
  assert.deepEqual([bad.tone, bad.label], ['critical', 'No coinciden'])
})

test('every phase of the reset the backend reports has a Spanish text', () => {
  Object.keys(View.PHASES).forEach((phase) => {
    assert.equal(View.resetPhase({ running: true, phase }), View.PHASES[phase])
  })
  assert.equal(View.resetPhase({ running: false, phase: null }), null)
})

test('the trim keeps the newest points', () => {
  assert.deepEqual(View.trim([1, 2, 3, 4], 2), [3, 4])
  assert.deepEqual(View.trim([1], 5), [1])
})

test('every status has a symbol next to its text', () => {
  assert.equal(View.icon('good'), '✓')
  assert.equal(View.icon('warning'), '!')
  assert.equal(View.icon('critical'), '✕')
  assert.equal(View.icon('neutral'), '·')
})
