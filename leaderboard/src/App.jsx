import { useEffect, useRef, useState } from "react";
import { CheckCircle, FileCode, Gauge, Moon, Sun, Trophy, Upload, Users, XCircle } from "lucide-react";

const API_URL = import.meta.env.VITE_API_URL || "http://localhost:8000";

// The ranking changes at most once a minute (one submission takes about that
// long), so polling every few seconds is plenty and simpler than a stream.
const LEADERBOARD_POLL_MS = 5000;
const SUBMISSION_POLL_MS = 2000;
const FINISHED = ["scored", "failed"];

function us(value) {
  return Number.isFinite(value) ? `${value.toFixed(1)} µs` : "–";
}

function useTheme() {
  const [dark, setDark] = useState(() => {
    const saved = localStorage.getItem("theme");
    return saved ? saved === "dark" : window.matchMedia("(prefers-color-scheme: dark)").matches;
  });
  useEffect(() => {
    document.documentElement.setAttribute("data-theme", dark ? "dark" : "light");
    localStorage.setItem("theme", dark ? "dark" : "light");
  }, [dark]);
  return [dark, setDark];
}

// Calls load() now and every `ms` until the component goes away or stop is true.
// load is a new function on every render, so the timer calls whichever is the
// latest through a ref instead of restarting each time.
function usePolling(load, ms, stop = false) {
  const latest = useRef(load);
  latest.current = load;
  useEffect(() => {
    if (stop) return undefined;
    const tick = () => latest.current();
    tick();
    const timer = setInterval(tick, ms);
    return () => clearInterval(timer);
  }, [ms, stop]);
}

function Stat({ icon: Icon, label, value, tone = "" }) {
  return (
    <section className={`stat ${tone}`}>
      <div className="stat-icon">
        <Icon size={18} aria-hidden="true" />
      </div>
      <div>
        <span>{label}</span>
        <strong>{value}</strong>
      </div>
    </section>
  );
}

function SubmitForm({ onSubmitted }) {
  const [contestant, setContestant] = useState(localStorage.getItem("contestant") || "");
  const [file, setFile] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  async function submit(event) {
    event.preventDefault();
    setBusy(true);
    setError("");
    const form = new FormData();
    form.append("contestant_id", contestant.trim());
    form.append("file", file);
    try {
      const response = await fetch(`${API_URL}/api/v1/submissions`, { method: "POST", body: form });
      const body = await response.json();
      if (!response.ok) {
        setError(body.detail || `The API answered ${response.status}.`);
        return;
      }
      localStorage.setItem("contestant", contestant.trim());
      setFile(null);
      event.target.reset();
      onSubmitted(body.id);
    } catch {
      setError(`Could not reach the API at ${API_URL}.`);
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="panel submit-panel" onSubmit={submit}>
      <div className="panel-title">
        <h2>
          <FileCode size={18} aria-hidden="true" /> Submit an exchange
        </h2>
        <span>zip of C++ source, at most 1 MiB</span>
      </div>
      <div className="submit-row">
        <label className="upload-dropzone">
          <Upload size={22} aria-hidden="true" />
          <strong>{file ? file.name : "Choose a .zip"}</strong>
          <small>CMakeLists.txt, a Makefile, or plain .cpp files. The program must listen on port 9000.</small>
          <input type="file" accept=".zip" onChange={(e) => setFile(e.target.files[0] || null)} disabled={busy} />
        </label>
        <div className="submit-fields">
          <input
            type="text"
            placeholder="Contestant name"
            value={contestant}
            onChange={(e) => setContestant(e.target.value)}
            disabled={busy}
            required
          />
          <button type="submit" disabled={!file || !contestant.trim() || busy}>
            {busy ? "Uploading…" : "Submit"}
          </button>
          {error && (
            <p className="message error">
              <XCircle size={14} aria-hidden="true" /> {error}
            </p>
          )}
        </div>
      </div>
    </form>
  );
}

function SubmissionStatus({ id }) {
  const [record, setRecord] = useState(null);
  const finished = record !== null && FINISHED.includes(record.status);

  const load = async () => {
    try {
      const response = await fetch(`${API_URL}/api/v1/submissions/${id}`);
      if (response.ok) setRecord(await response.json());
    } catch {
      // Keep the last status shown; the next poll tries again.
    }
  };
  usePolling(load, SUBMISSION_POLL_MS, finished);

  if (record === null) return null;
  const waiting = record.status === "queued" && record.queue_position !== undefined
    ? ` (${record.queue_position} ahead)` : "";
  return (
    <section className="panel status-panel">
      <div className="panel-title">
        <h2>Your latest submission</h2>
        <span className="mono">{id}</span>
      </div>
      <p className={`status ${record.status}`}>
        {record.status === "scored" && <CheckCircle size={16} aria-hidden="true" />}
        {record.status === "failed" && <XCircle size={16} aria-hidden="true" />}
        {record.status}{waiting}
      </p>
      {record.status === "scored" && (
        <p>
          p99 {us(Number(record.p99_us))}, the best of its runs ({record.runs_p99_us.split(" ").join(", ")} µs).
          p50 {us(Number(record.p50_us))}, {Number(record.trades).toLocaleString()} trades.
        </p>
      )}
      {record.status === "failed" && (
        <>
          <p>
            Failed at <strong>{record.stage}</strong>: {record.reason}
          </p>
          {record.log && <pre>{record.log}</pre>}
        </>
      )}
    </section>
  );
}

export default function App() {
  const [dark, setDark] = useTheme();
  const [rows, setRows] = useState([]);
  const [online, setOnline] = useState(true);
  const [submissionId, setSubmissionId] = useState(localStorage.getItem("submission"));

  const loadLeaderboard = async () => {
    try {
      const response = await fetch(`${API_URL}/api/v1/leaderboard`);
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      setRows(await response.json());
      setOnline(true);
    } catch {
      setOnline(false);
    }
  };
  usePolling(loadLeaderboard, LEADERBOARD_POLL_MS);

  function submitted(id) {
    localStorage.setItem("submission", id);
    setSubmissionId(id);
  }

  const leader = rows[0];
  return (
    <main className="shell">
      <header className="topbar">
        <div>
          <div className="eyebrow">Exchange benchmarking</div>
          <h1>Leaderboard</h1>
        </div>
        <div className="topbar-actions">
          <span className={`status-pill ${online ? "connected" : "offline"}`}>
            {online ? "API connected" : "API unreachable"}
          </span>
          <button className="icon-button" onClick={() => setDark(!dark)} aria-label="Toggle dark mode">
            {dark ? <Sun size={18} /> : <Moon size={18} />}
          </button>
        </div>
      </header>

      <section className="stats-grid" aria-label="Summary">
        <Stat icon={Trophy} label="Leader" value={leader ? leader.contestant : "No scores yet"} tone="gold" />
        <Stat icon={Gauge} label="Best p99" value={leader ? us(leader.p99_us) : "–"} />
        <Stat icon={Users} label="Contestants ranked" value={rows.length} />
      </section>

      <div className="two-columns">
        <SubmitForm onSubmitted={submitted} />
        {submissionId && <SubmissionStatus key={submissionId} id={submissionId} />}
      </div>

      <section className="panel table-panel">
        <div className="panel-title">
          <h2>Standings</h2>
          <span>ranked by p99 order latency, lower is better</span>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Rank</th>
                <th>Contestant</th>
                <th>Submission</th>
                <th>p99</th>
                <th>p50</th>
                <th>p99.9</th>
                <th>Max</th>
                <th>Trades</th>
                <th>Scored</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.contestant}>
                  <td>#{row.rank}</td>
                  <td className="contestant">{row.contestant}</td>
                  <td className="mono">{row.submission}</td>
                  <td className="score">{us(row.p99_us)}</td>
                  <td>{us(row.p50_us)}</td>
                  <td>{us(row.p999_us)}</td>
                  <td>{us(row.max_us)}</td>
                  <td>{row.trades.toLocaleString()}</td>
                  <td>{new Date(row.scored_at * 1000).toLocaleString()}</td>
                </tr>
              ))}
              {rows.length === 0 && (
                <tr>
                  <td className="empty" colSpan="9">
                    No scored submissions yet.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  );
}
