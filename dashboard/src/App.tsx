import React, { useCallback, useEffect, useRef, useState } from 'react';
import { ThroughputChart } from './components/ThroughputChart';
import type { DlqItem, JobItem, MetricsSnapshot } from './types';

const INITIAL_METRICS: MetricsSnapshot = {
  throughputPerSec: 0,
  p50LatencyMs: 0,
  p95LatencyMs: 0,
  queues: { high: 0, default: 0, low: 0, delayed: 0, processing: 0 },
  totals: { pending: 0, active: 0, completed: 0, failed: 0, deadLetter: 0 },
  activeWorkers: [],
};

interface ChartPoint {
  label: string;
  throughput: number;
  p95: number;
}

export const App: React.FC = () => {
  const [wsConnected, setWsConnected] = useState(false);
  const [metrics, setMetrics] = useState<MetricsSnapshot>(INITIAL_METRICS);
  const [jobs, setJobs] = useState<JobItem[]>([]);
  const [dlqItems, setDlqItems] = useState<DlqItem[]>([]);
  const [history, setHistory] = useState<ChartPoint[]>([]);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [banner, setBanner] = useState<string | null>(null);
  const wsRef = useRef<WebSocket | null>(null);

  const refreshLists = useCallback(async () => {
    try {
      const [jobsRes, dlqRes, metricsRes] = await Promise.all([
        fetch('/api/v1/jobs?limit=32'),
        fetch('/api/v1/dlq?limit=50'),
        fetch('/api/v1/metrics'),
      ]);
      if (jobsRes.ok) {
        const data = (await jobsRes.json()) as { jobs: JobItem[] };
        setJobs(data.jobs);
      }
      if (dlqRes.ok) {
        const data = (await dlqRes.json()) as { items: DlqItem[] };
        setDlqItems(data.items);
      }
      if (metricsRes.ok) {
        const snap = (await metricsRes.json()) as MetricsSnapshot;
        setMetrics(snap);
      }
    } catch {
      // Transient fetch errors handled gracefully
    }
  }, []);

  useEffect(() => {
    void refreshLists();

    let cancelled = false;
    let reconnectTimer: number | undefined;

    const connectWs = () => {
      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const socket = new WebSocket(`${proto}//${window.location.host}/ws/telemetry`);
      wsRef.current = socket;

      socket.onopen = () => {
        if (!cancelled) setWsConnected(true);
      };

      socket.onclose = () => {
        if (!cancelled) {
          setWsConnected(false);
          reconnectTimer = window.setTimeout(connectWs, 1500);
        }
      };

      socket.onmessage = (evt) => {
        try {
          const msg = JSON.parse(evt.data as string) as {
            type: string;
            timestamp: string;
            data: Record<string, unknown>;
          };

          if (msg.type === 'metrics:snapshot') {
            const snap = msg.data as unknown as MetricsSnapshot & {
              recentJobs?: JobItem[];
            };
            setMetrics(snap);
            if (Array.isArray(snap.recentJobs)) {
              setJobs(snap.recentJobs);
            }
            setHistory((prev) => [
              ...prev.slice(-39),
              {
                label: new Date(msg.timestamp).toLocaleTimeString(),
                throughput: snap.throughputPerSec,
                p95: snap.p95LatencyMs,
              },
            ]);
          } else if (
            msg.type.startsWith('job:')
          ) {
            void refreshLists();
          }
        } catch {
          // Ignore malformed WS frames
        }
      };
    };

    connectWs();
    const fallbackPoll = window.setInterval(() => {
      void refreshLists();
    }, 2500);

    return () => {
      cancelled = true;
      window.clearInterval(fallbackPoll);
      if (reconnectTimer) window.clearTimeout(reconnectTimer);
      wsRef.current?.close();
    };
  }, [refreshLists]);

  const triggerBurst = async (count: number) => {
    setBusyAction(`burst-${count}`);
    setBanner(null);
    try {
      const res = await fetch('/api/v1/jobs/burst', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ count, failureRate: 0.08 }),
      });
      if (!res.ok) {
        const err = (await res.json()) as { message?: string };
        setBanner(err.message ?? `Request rejected (HTTP ${res.status})`);
      } else {
        setBanner(`Enqueued ${count} distributed jobs across priority tiers.`);
      }
      await refreshLists();
    } finally {
      setBusyAction(null);
    }
  };

  const triggerPoisonPill = async () => {
    setBusyAction('poison');
    setBanner(null);
    try {
      const res = await fetch('/api/v1/jobs', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': `poison-${Date.now()}`,
        },
        body: JSON.stringify({
          jobType: 'webhook',
          priority: 5,
          maxRetries: 1,
          payload: {
            simulateFailure: true,
            targetUrl: 'https://payments.invalid/callback',
          },
        }),
      });
      if (res.ok) {
        setBanner(
          'Submitted poison-pill webhook job (retries once with backoff, then enters DLQ).'
        );
      }
      await refreshLists();
    } finally {
      setBusyAction(null);
    }
  };

  const replaySingle = async (dlqId: string) => {
    setBusyAction(dlqId);
    try {
      await fetch(`/api/v1/dlq/${dlqId}/replay`, { method: 'POST' });
      await refreshLists();
    } finally {
      setBusyAction(null);
    }
  };

  const replayAll = async () => {
    setBusyAction('replay-all');
    try {
      await fetch('/api/v1/dlq/replay', { method: 'POST' });
      await refreshLists();
    } finally {
      setBusyAction(null);
    }
  };

  const queuedTotal =
    metrics.queues.high +
    metrics.queues.default +
    metrics.queues.low +
    metrics.queues.delayed;

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="title-block">
          <h1>Distributed Task Processing Engine</h1>
          <p>
            Redis Priority Queues · PostgreSQL Outbox · Atomic Lua Rate Limiting
            · Dead-Letter Replay
          </p>
        </div>

        <div className="actions">
          <span className="pill">
            <span
              className={`dot ${wsConnected ? 'dot-live' : 'dot-offline'}`}
            />
            {wsConnected ? 'WebSocket Live (500ms)' : 'Reconnecting WS...'}
          </span>

          <button
            className="btn btn-primary"
            disabled={busyAction !== null}
            onClick={() => void triggerBurst(50)}
          >
            Trigger Burst (50 Jobs)
          </button>

          <button
            className="btn"
            disabled={busyAction !== null}
            onClick={() => void triggerBurst(500)}
          >
            Burst 500
          </button>

          <button
            className="btn btn-danger"
            disabled={busyAction !== null}
            onClick={() => void triggerPoisonPill()}
          >
            Inject Poison Pill
          </button>
        </div>
      </header>

      {banner && (
        <div className="card" style={{ padding: '10px 14px', fontSize: '0.86rem' }}>
          {banner}
        </div>
      )}

      <section className="kpi-grid">
        <div className="card">
          <div className="kpi-label">Throughput (10s avg)</div>
          <div className="kpi-value">{metrics.throughputPerSec.toFixed(1)} /s</div>
          <div className="kpi-sub">
            Completed total: {metrics.totals.completed}
          </div>
        </div>

        <div className="card">
          <div className="kpi-label">Worker Latency (p50 / p95)</div>
          <div className="kpi-value">
            {metrics.p50LatencyMs} / {metrics.p95LatencyMs} ms
          </div>
          <div className="kpi-sub">End-to-end processor execution</div>
        </div>

        <div className="card">
          <div className="kpi-label">Queued &amp; In-Flight</div>
          <div className="kpi-value">
            {queuedTotal} / {metrics.queues.processing}
          </div>
          <div className="kpi-sub">
            High {metrics.queues.high} · Default {metrics.queues.default} ·
            Delayed {metrics.queues.delayed}
          </div>
        </div>

        <div className="card">
          <div className="kpi-label">Active Workers / DLQ</div>
          <div className="kpi-value">
            {metrics.activeWorkers.length} / {dlqItems.length}
          </div>
          <div className="kpi-sub">
            Dead-lettered total: {metrics.totals.deadLetter}
          </div>
        </div>
      </section>

      <section className="grid-2">
        <div className="card">
          <div className="section-header">
            <h2>Live Throughput Stream</h2>
            <span className="muted" style={{ fontSize: '0.8rem' }}>
              Last {history.length} ticks
            </span>
          </div>
          <ThroughputChart points={history} />
        </div>

        <div className="card">
          <div className="section-header">
            <h2>Worker Cluster Heartbeats</h2>
            <span className="muted" style={{ fontSize: '0.8rem' }}>
              {metrics.activeWorkers.length} online
            </span>
          </div>
          <div className="worker-list">
            {metrics.activeWorkers.length === 0 ? (
              <div className="muted" style={{ fontSize: '0.85rem' }}>
                No active worker heartbeats detected.
              </div>
            ) : (
              metrics.activeWorkers.map((w) => (
                <div key={w.workerId} className="worker-row">
                  <div>
                    <div className="mono" style={{ fontWeight: 600 }}>
                      {w.workerId}
                    </div>
                    <div className="muted" style={{ fontSize: '0.76rem' }}>
                      Processed: {w.processedCount} · RSS: {w.memoryRssMb} MB
                    </div>
                  </div>
                  <span
                    className={`badge ${
                      w.status === 'busy' ? 'badge-ACTIVE' : 'badge-COMPLETED'
                    }`}
                  >
                    {w.status.toUpperCase()}
                  </span>
                </div>
              ))
            )}
          </div>
        </div>
      </section>

      <section className="card">
        <div className="section-header">
          <h2>Real-Time Job State Stream</h2>
          <span className="muted" style={{ fontSize: '0.8rem' }}>
            Pending (Yellow) → Active (Blue) → Completed (Green) / Failed (Red)
          </span>
        </div>
        <div className="job-stream">
          {jobs.length === 0 ? (
            <div className="muted" style={{ fontSize: '0.85rem' }}>
              Click &ldquo;Trigger Burst (50 Jobs)&rdquo; to watch jobs flow
              through the cluster.
            </div>
          ) : (
            jobs.map((job) => (
              <div key={job.id} className={`job-card status-${job.status}`}>
                <div
                  style={{
                    display: 'flex',
                    justifyContent: 'space-between',
                    alignItems: 'center',
                  }}
                >
                  <span className="mono" style={{ fontWeight: 600 }}>
                    {job.id.slice(0, 8)}
                  </span>
                  <span className={`badge badge-${job.status}`}>
                    {job.status}
                  </span>
                </div>
                <div>
                  Type: <strong>{job.job_type}</strong> · Queue:{' '}
                  <strong>{job.queue_name}</strong>
                </div>
                <div className="muted" style={{ fontSize: '0.76rem' }}>
                  Retries: {job.retry_count}/{job.max_retries}
                  {job.latency_ms !== null ? ` · ${job.latency_ms} ms` : ''}
                </div>
              </div>
            ))
          )}
        </div>
      </section>

      <section className="card">
        <div className="section-header">
          <h2>Dead-Letter Queue (DLQ) Manager</h2>
          <button
            className="btn"
            disabled={dlqItems.length === 0 || busyAction !== null}
            onClick={() => void replayAll()}
          >
            Replay All ({dlqItems.length})
          </button>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Job ID</th>
                <th>Type</th>
                <th>Retries</th>
                <th>Error</th>
                <th>Failed At</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody>
              {dlqItems.length === 0 ? (
                <tr>
                  <td colSpan={6} className="muted">
                    No failed jobs in the Dead-Letter Queue.
                  </td>
                </tr>
              ) : (
                dlqItems.map((item) => (
                  <tr key={item.id}>
                    <td className="mono">{item.job_id.slice(0, 8)}</td>
                    <td>{item.job_type}</td>
                    <td>{item.retry_count}</td>
                    <td style={{ maxWidth: '380px' }}>{item.error_message}</td>
                    <td>{new Date(item.failed_at).toLocaleTimeString()}</td>
                    <td>
                      <button
                        className="btn btn-primary"
                        disabled={busyAction !== null}
                        onClick={() => void replaySingle(item.id)}
                      >
                        Replay
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
};
