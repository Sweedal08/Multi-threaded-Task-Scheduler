import React, { useEffect, useState } from 'react'

const BLANK = {
  submitted: 0, completed: 0, succeeded: 0, failed: 0, retried: 0,
  attempts: 0, running: 0, queued: 0, dlqSize: 0, workers: 0,
  shutdown: false, throughputPerSecond: 0,
}

export default function App() {
  const [stats, setStats] = useState(BLANK)
  const [dlq, setDlq] = useState([])
  const [speed, setSpeed] = useState([])

  const loadDlq = () =>
    fetch('/api/dlq').then((r) => r.json()).then((d) => setDlq(d.entries || []))

  useEffect(() => {
    fetch('/api/stats').then((r) => r.json()).then(setStats).catch(() => {})
    loadDlq()

    const es = new EventSource('/api/events')
    es.onmessage = (e) => {
      try {
        const s = JSON.parse(e.data)
        setStats(s)
        setSpeed((prev) => [...prev.slice(-59), { t: Date.now(), c: s.completed }])
      } catch (_) {}
    }
    es.onerror = () => {}
    return () => es.close()
  }, [])

  const replay = async () => {
    const res = await fetch('/api/dlq/replay', { method: 'POST' })
    await res.json()
    loadDlq()
  }

  const cards = [
    ['Queued', stats.queued, null],
    ['Running', stats.running, null],
    ['Succeeded', stats.succeeded, null],
    ['Retried', stats.retried, null],
    ['Failed (DLQ)', stats.failed, stats.dlqSize],
    ['Submitted', stats.submitted, null],
    ['Completed', stats.completed, stats.completed === stats.submitted ? 'done' : null],
    ['Throughput', stats.throughputPerSecond, 'jobs/s'],
  ]

  return (
    <>
      <header>
        <h1><span className="dot">●</span> Multi-threaded Task Scheduler</h1>
        <span style={{ color: '#8b949e', fontSize: 13 }}>
          {stats.workers} workers · {stats.shutdown ? 'stopped' : 'running'}
        </span>
      </header>

      <main>
        <div className="cards">
          {cards.map(([label, value, sub]) => (
            <div className="card" key={label}>
              <div className="label">{label}</div>
              <div className="value">{value}</div>
              {sub != null && <div className="sub">{sub}</div>}
            </div>
          ))}
        </div>

        <Sparkline points={speed} />

        <div className="panel">
          <h2>Dead-letter queue</h2>
          {dlq.length === 0 ? (
            <div className="empty">Nothing here — failed jobs that exhaust retries land in this queue.</div>
          ) : (
            <table>
              <thead>
                <tr><th>#</th><th>Name</th><th>Attempts</th><th>Error</th></tr>
              </thead>
              <tbody>
                {dlq.map((e) => (
                  <tr key={e.taskId}>
                    <td>{e.taskId}</td>
                    <td>{e.name}</td>
                    <td>{e.attempts}</td>
                    <td className="error">{e.error}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
          <div style={{ marginTop: 12 }}>
            <button className="ghost" onClick={replay} disabled={dlq.length === 0}>
              Replay all
            </button>
          </div>
        </div>
      </main>
    </>
  )
}

function Sparkline({ points }) {
  const height = 60
  const width = 300
  if (points.length < 2) return null
  const deltas = []
  for (let i = 1; i < points.length; i++) deltas.push(points[i].c - points[i - 1].c)
  const max = Math.max(...deltas, 1)
  const step = width / Math.max(deltas.length - 1, 1)
  const pts = deltas.map((d, i) => `${(i * step).toFixed(1)},${height - (d / max) * (height - 6) - 3}`)
  const last = deltas[deltas.length - 1]
  return (
    <div className="panel">
      <h2>Completion rate (jobs / sample)</h2>
      <svg viewBox={`0 0 ${width} ${height}`} style={{ width: '100%', maxWidth: 900, height: 'auto' }}>
        <polyline points={pts.join(' ')} fill="none" stroke="#3fb950" strokeWidth="2" />
      </svg>
      <div className="empty">latest sample: {last} completed in the last update</div>
    </div>
  )
}
