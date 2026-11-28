import { StrictMode, useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { createRoot } from "react-dom/client";
import "./styles.css";

type Status = "pending" | "delivered" | "failed";
type Scenario = "ok" | "transient" | "rejected";
type Event = {
  id: string;
  topic: string;
  payload: Record<string, unknown>;
  status: Status;
  scenario: Scenario;
  attempt_count: number;
  next_attempt_at: string;
  created_at: string;
};
type Attempt = {
  number: number;
  started_at: string;
  status_code: number | null;
  duration_ms: number;
  error: string | null;
};
type Detail = Event & { attempts: Attempt[] };
type Metric = { status: Status; event_count: number; attempt_count: number; failed_attempt_count: number };

const scenarios: Record<Scenario, string> = {
  ok: "Immediate success",
  transient: "Temporary outage",
  rejected: "Permanent rejection",
};
const scenarioDescriptions: Record<Scenario, string> = {
  ok: "The receiver returns HTTP 200 on the first attempt.",
  transient: "The receiver returns HTTP 503 twice. RelayWatch retries after 2 and 5 seconds, then receives HTTP 200.",
  rejected: "The receiver returns HTTP 422. RelayWatch records the rejection and stops delivery.",
};
const filters = ["all", "pending", "delivered", "failed"] as const;
const time = new Intl.DateTimeFormat(undefined, { timeStyle: "medium" });
const emptyMetrics = { event_count: 0, attempt_count: 0, failed_attempt_count: 0 };
const demoPollingWindow = 30_000;

async function api<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, init);
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    throw new Error(typeof error?.detail === "string" ? error.detail : `HTTP ${response.status}`);
  }
  return response.json() as Promise<T>;
}

function StatusLabel({ status }: { status: Status }) {
  return <span className={`status ${status}`}>{status}</span>;
}

function DeliveryMetrics({ refresh, publicDemo }: { refresh: number; publicDemo: boolean }) {
  const [hours, setHours] = useState(24);
  const [metrics, setMetrics] = useState<Metric[] | null>(null);
  const [error, setError] = useState("");

  useEffect(() => {
    const controller = new AbortController();
    const stopAt = Date.now() + demoPollingWindow;
    let timer: number;
    async function poll() {
      try {
        const rows = await api<Metric[]>(`/api/metrics?hours=${hours}`, { signal: controller.signal });
        if (controller.signal.aborted) return;
        setMetrics(rows);
        setError("");
      } catch (failure) {
        if (!controller.signal.aborted) setError((failure as Error).message);
      } finally {
        if (!controller.signal.aborted && (!publicDemo || Date.now() < stopAt)) {
          timer = window.setTimeout(poll, 2000);
        }
      }
    }
    void poll();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [hours, refresh, publicDemo]);

  return (
    <section className="panel metrics" aria-labelledby="metrics-title">
      <div className="panel-heading">
        <h2 id="metrics-title">Delivery totals</h2>
        <label>
          <span className="sr-only">Metrics time range</span>
          <select value={hours} onChange={(event) => {
            setMetrics(null);
            setHours(Number(event.target.value));
          }}>
            <option value={1}>Past hour</option>
            <option value={24}>Past 24 hours</option>
            <option value={168}>Past week</option>
          </select>
        </label>
      </div>
      {error && <p role="alert" className="message error">Couldn’t load totals. {error}</p>}
      {!metrics && !error && <p className="message">Loading totals…</p>}
      {metrics && (
        <div className="metrics-body">
          <table>
            <thead><tr><th>Status</th><th>Events</th><th>Attempts</th><th>Failed attempts</th></tr></thead>
            <tbody>
              {(["pending", "delivered", "failed"] as const).map((status) => {
                const row = metrics.find((item) => item.status === status) ?? emptyMetrics;
                return <tr key={status}><td><StatusLabel status={status} /></td><td>{row.event_count}</td><td>{row.attempt_count}</td><td>{row.failed_attempt_count}</td></tr>;
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function App() {
  const [events, setEvents] = useState<Event[]>([]);
  const [selected, setSelected] = useState<string | null>(null);
  const [detail, setDetail] = useState<Detail | null>(null);
  const [scenario, setScenario] = useState<Scenario>("transient");
  const [filter, setFilter] = useState<(typeof filters)[number]>("all");
  const [refresh, setRefresh] = useState(0);
  const [listError, setListError] = useState("");
  const [actionError, setActionError] = useState("");
  const [detailError, setDetailError] = useState("");
  const [loaded, setLoaded] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [publicDemo, setPublicDemo] = useState(true);
  const retryRequest = useRef<{ scenario: Scenario; key: string } | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    void api<{ public_demo: boolean }>("/api/config", { signal: controller.signal })
      .then((config) => setPublicDemo(config.public_demo))
      .catch(() => {});
    return () => controller.abort();
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    const stopAt = Date.now() + demoPollingWindow;
    const url = filter === "all" ? "/api/events" : `/api/events?status=${filter}`;
    let timer: number;
    async function poll() {
      try {
        const rows = await api<Event[]>(url, { signal: controller.signal });
        if (controller.signal.aborted) return;
        setEvents(rows);
        setLoaded(true);
        setListError("");
      } catch (error) {
        if (!controller.signal.aborted) setListError((error as Error).message);
      } finally {
        if (!controller.signal.aborted && (!publicDemo || Date.now() < stopAt)) {
          timer = window.setTimeout(poll, 1500);
        }
      }
    }
    void poll();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [filter, refresh, publicDemo]);

  useEffect(() => {
    if (!selected) return;
    const controller = new AbortController();
    const stopAt = Date.now() + demoPollingWindow;
    let timer: number;
    async function poll() {
      try {
        const event = await api<Detail>(`/api/events/${selected}`, { signal: controller.signal });
        if (controller.signal.aborted) return;
        setDetail(event);
        setDetailError("");
        if (event.status !== "pending") return;
      } catch (error) {
        if (!controller.signal.aborted) setDetailError((error as Error).message);
      }
      if (!controller.signal.aborted && (!publicDemo || Date.now() < stopAt)) {
        timer = window.setTimeout(poll, 1000);
      }
    }
    void poll();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [selected, publicDemo]);

  function selectEvent(id: string) {
    if (id === selected) return;
    setDetail(null);
    setDetailError("");
    setSelected(id);
  }

  function changeFilter(status: (typeof filters)[number]) {
    setEvents([]);
    setLoaded(false);
    setListError("");
    setFilter(status);
  }

  async function enqueue(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (submitting) return;
    setSubmitting(true);
    setActionError("");
    const key = retryRequest.current?.scenario === scenario
      ? retryRequest.current.key
      : crypto.randomUUID();
    retryRequest.current = { scenario, key };
    try {
      const row = await api<Event>("/api/events", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": key },
        body: JSON.stringify({
          topic: "invoice.paid",
          scenario,
          payload: { invoice: "INV-DEMO-0042", amount_minor: 2500, currency: "INR" },
        }),
      });
      retryRequest.current = null;
      changeFilter("all");
      selectEvent(row.id);
      setRefresh((previous) => previous + 1);
    } catch (error) {
      setActionError((error as Error).message);
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <>
      <header className="bar">
        <div className="bar-content">
          <span className="brand"><span className="brand-mark" aria-hidden="true">↗</span> RelayWatch</span>
          <a href="/docs">API docs <span aria-hidden="true">↗</span></a>
        </div>
      </header>
      <main>
        <section className="intro">
          <h1>Webhook deliveries</h1>
          <p>Queue a demo event and follow each attempt through to delivery or failure.</p>
        </section>
        <form className="create" onSubmit={enqueue}>
          <label htmlFor="scenario">Receiver response</label>
          <select
            id="scenario"
            aria-describedby="scenario-note"
            disabled={submitting}
            value={scenario}
            onChange={(event) => {
              setScenario(event.target.value as Scenario);
              setActionError("");
            }}
          >
            {Object.entries(scenarios).map(([value, label]) => <option value={value} key={value}>{label}</option>)}
          </select>
          <button className="primary" disabled={submitting}>{submitting ? "Queueing…" : "Queue demo event"}</button>
          <p className="scenario-note" id="scenario-note">{scenarioDescriptions[scenario]}</p>
          {actionError && <p role="alert" className="error">{actionError}</p>}
        </form>

        <div className="grid">
          <section className="panel" aria-labelledby="queue-title">
            <div className="panel-heading">
              <h2 id="queue-title">Latest events</h2>
              <label>
                <span className="sr-only">Filter by status</span>
                <select value={filter} onChange={(event) => changeFilter(event.target.value as typeof filter)}>
                  {filters.map((value) => <option value={value} key={value}>{value === "all" ? "All statuses" : value}</option>)}
                </select>
              </label>
            </div>
            {listError && <p role="alert" className="message error">Couldn’t load the queue. {listError}</p>}
            {events.length > 0 ? (
              <ul className="queue">
                {events.map((row) => (
                  <li key={row.id}>
                    <button className="queue-row" aria-pressed={row.id === selected} onClick={() => selectEvent(row.id)}>
                      <span><strong>{row.topic}</strong><small>{row.id.slice(0, 8)} · {time.format(new Date(row.created_at))}</small></span>
                      <StatusLabel status={row.status} />
                    </button>
                  </li>
                ))}
              </ul>
            ) : !listError && (
              <p className="message">{loaded ? (filter === "all" ? "No events yet. Queue a demo event to get started." : `No ${filter} events.`) : "Loading events…"}</p>
            )}
          </section>

          <section className="panel" aria-labelledby="detail-title">
            <div className="panel-heading">
              <h2 id="detail-title">Delivery details</h2>
              {detail && <StatusLabel status={detail.status} />}
            </div>
            {detailError && <p role="alert" className="message error">{detailError}</p>}
            {!detail && !detailError && <p className="message">{selected ? "Loading delivery…" : "Select an event to inspect its delivery attempts."}</p>}
            {detail && (
              <div className="detail">
                <dl>
                  <dt>Event ID</dt><dd className="event-id">{detail.id}</dd>
                  <dt>Scenario</dt><dd>{scenarios[detail.scenario]}</dd>
                  {detail.status === "pending" && <><dt>Next attempt</dt><dd>{time.format(new Date(detail.next_attempt_at))}</dd></>}
                </dl>
                <h3>Attempt history</h3>
                {detail.attempts.length ? (
                  <table>
                    <thead><tr><th>Attempt</th><th>Result</th><th>Duration</th></tr></thead>
                    <tbody>
                      {detail.attempts.map((attempt) => (
                        <tr key={attempt.number}>
                          <td>
                            #{attempt.number}
                            <time className="attempt-time" dateTime={attempt.started_at}>
                              {time.format(new Date(attempt.started_at))}
                            </time>
                          </td>
                          <td>{attempt.status_code ? `HTTP ${attempt.status_code}` : attempt.error}</td>
                          <td>{attempt.duration_ms} ms</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                ) : <p className="muted">Waiting for the worker to pick up this event.</p>}
                <details><summary>Event payload</summary><pre>{JSON.stringify(detail.payload, null, 2)}</pre></details>
              </div>
            )}
          </section>
        </div>
        <DeliveryMetrics refresh={refresh} publicDemo={publicDemo} />
      </main>
    </>
  );
}

createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
