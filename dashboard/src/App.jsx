import { useEffect, useMemo, useState } from "react";
import { getDates, getSummary, getOffers, getMetrics } from "./api";

const BANDS = ["ALL", "LOW", "MEDIUM", "HIGH"];
// Band cut-offs from score.py. Rendered as ticks so an analyst can see
// how close a decision was to flipping.
const THRESHOLDS = [52, 72];

const inr = (n) =>
  n == null ? "—" : new Intl.NumberFormat("en-IN", {
    style: "currency", currency: "INR", maximumFractionDigits: 0,
  }).format(n);

const pct = (n) => (n == null ? "—" : `${(n * 100).toFixed(0)}%`);

/* The signature element: where this score sits on 0-100, with the band
   thresholds marked. A band label alone hides whether 71 or 51 was a
   near miss - which is exactly what gets pulled for manual review. */
function ScoreSpine({ score, band }) {
  return (
    <div className="spine" title={`${score} / 100`}>
      <div className="spine-track">
        {THRESHOLDS.map((t) => (
          <span key={t} className="spine-tick" style={{ left: `${t}%` }} />
        ))}
        <span
          className={`spine-dot band-${band.toLowerCase()}`}
          style={{ left: `${score}%` }}
        />
      </div>
      <span className="spine-value">{Number(score).toFixed(0)}</span>
    </div>
  );
}

function Composition({ bands, scored }) {
  const order = ["LOW", "MEDIUM", "HIGH"];
  const map = Object.fromEntries(bands.map((b) => [b.risk_band, b]));
  return (
    <div className="composition">
      <div className="composition-bar">
        {order.map((b) => {
          const count = map[b]?.count ?? 0;
          if (!count) return null;
          return (
            <div
              key={b}
              className={`composition-seg band-${b.toLowerCase()}`}
              style={{ width: `${(count / scored) * 100}%` }}
            />
          );
        })}
      </div>
      <div className="composition-legend">
        {order.map((b) => (
          <div key={b} className="legend-item">
            <span className={`swatch band-${b.toLowerCase()}`} />
            <span className="legend-label">{b}</span>
            <span className="legend-count">{map[b]?.count ?? 0}</span>
            <span className="legend-sub">avg {map[b]?.avg_score ?? "—"}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

export default function App() {
  const [dates, setDates] = useState([]);
  const [date, setDate] = useState("");
  const [summary, setSummary] = useState(null);
  const [metrics, setMetrics] = useState([]);
  const [data, setData] = useState(null);
  const [band, setBand] = useState("ALL");
  const [status, setStatus] = useState("ALL");
  const [q, setQ] = useState("");
  const [page, setPage] = useState(1);
  const [error, setError] = useState(null);

  useEffect(() => {
    getDates()
      .then((d) => { setDates(d); setDate(d[0]?.score_date ?? ""); })
      .catch((e) => setError(e.message));
  }, []);

  useEffect(() => {
    if (!date) return;
    Promise.all([getSummary(date), getMetrics(date)])
      .then(([s, m]) => { setSummary(s); setMetrics(m); })
      .catch((e) => setError(e.message));
  }, [date]);

  useEffect(() => {
    if (!date) return;
    getOffers({ date, band, status, q, page })
      .then(setData)
      .catch((e) => setError(e.message));
  }, [date, band, status, q, page]);

  useEffect(() => { setPage(1); }, [band, status, q, date]);

  const orphanRate = useMemo(
    () => metrics.find((m) => m.metric_name === "txn_orphan_pct")?.metric_value,
    [metrics]
  );

  const pages = data ? Math.ceil(data.total / data.limit) : 1;

  if (error) {
    return (
      <div className="empty">
        <h1>Can't reach the API</h1>
        <p>{error}</p>
        <p className="empty-hint">
          Start it with <code>npm run dev</code> in the <code>api</code> folder,
          and check the containers are up.
        </p>
      </div>
    );
  }

  return (
    <div className="app">
      <header className="masthead">
        <div className="brand">
          <span className="brand-mark">CF</span>
          <div>
            <h1>CreditFlow</h1>
            <p>Pre-approved lending book — overnight scoring run</p>
          </div>
        </div>
        <label className="date-picker">
          <span>As of</span>
          <select value={date} onChange={(e) => setDate(e.target.value)}>
            {dates.map((d) => (
              <option key={d.score_date} value={d.score_date}>
                {d.score_date} · {d.offer_count}
              </option>
            ))}
          </select>
        </label>
      </header>

      {summary?.totals && (
        <section className="overview">
          <div className="overview-main">
            <p className="eyebrow">Book composition</p>
            <Composition bands={summary.bands} scored={summary.totals.scored} />
          </div>
          <dl className="figures">
            <div>
              <dt>Scored</dt>
              <dd>{summary.totals.scored}</dd>
            </div>
            <div>
              <dt>Approved</dt>
              <dd>{summary.totals.approved}</dd>
              <dd className="sub">
                {((summary.totals.approved / summary.totals.scored) * 100).toFixed(0)}% of book
              </dd>
            </div>
            <div>
              <dt>Policy knockouts</dt>
              <dd>{summary.totals.knocked_out}</dd>
              <dd className="sub">hard-declined on repayment or dormancy</dd>
            </div>
            <div>
              <dt>Exposure offered</dt>
              <dd>{inr(summary.totals.total_sanctioned)}</dd>
              <dd className="sub">avg {inr(summary.totals.avg_offer)}</dd>
            </div>
          </dl>
        </section>
      )}

      {orphanRate != null && (
        <p className={`quality ${orphanRate > 5 ? "quality-warn" : ""}`}>
          Unmatched transaction keys this run: <strong>{orphanRate}%</strong>
          <span> — dropped from scoring, tracked for upstream drift.</span>
        </p>
      )}

      <section className="controls">
        <div className="segmented">
          {BANDS.map((b) => (
            <button
              key={b}
              className={band === b ? "is-active" : ""}
              onClick={() => setBand(b)}
            >
              {b === "ALL" ? "All bands" : b}
            </button>
          ))}
        </div>
        <div className="segmented">
          {[["ALL", "All"], ["approved", "Approved"], ["declined", "Declined"]].map(
            ([v, label]) => (
              <button
                key={v}
                className={status === v ? "is-active" : ""}
                onClick={() => setStatus(v)}
              >
                {label}
              </button>
            )
          )}
        </div>
        <input
          className="search"
          placeholder="Find customer ID or name"
          value={q}
          onChange={(e) => setQ(e.target.value)}
        />
      </section>

      <table className="ledger">
        <thead>
          <tr>
            <th>Customer</th>
            <th className="num">Score</th>
            <th className="num">EMI bounces</th>
            <th className="num">Salary months</th>
            <th className="num">Offer</th>
            <th className="num">Rate</th>
            <th>Decision</th>
          </tr>
        </thead>
        <tbody>
          {data?.offers.map((o) => (
            <tr key={o.customer_id} className={o.approved ? "" : "is-declined"}>
              <td>
                <span className="cust-id">{o.customer_id}</span>
                <span className="cust-name">{o.full_name}</span>
              </td>
              <td className="num">
                <ScoreSpine score={o.credit_score} band={o.risk_band} />
              </td>
              <td className="num">
                {o.emi_bounce_count}
                <span className="sub"> / {pct(o.emi_bounce_rate)}</span>
              </td>
              <td className="num">{o.salary_credit_months}<span className="sub"> / 12</span></td>
              <td className="num">{o.approved ? inr(o.sanctioned_amount) : "—"}</td>
              <td className="num">{o.interest_rate ? `${o.interest_rate}%` : "—"}</td>
              <td className="reason">
                {o.knocked_out && <span className="ko">Knockout</span>}
                {o.decision_reason}
              </td>
            </tr>
          ))}
          {data && data.offers.length === 0 && (
            <tr>
              <td colSpan={7} className="no-rows">
                No customers match these filters. Widen the band or clear the search.
              </td>
            </tr>
          )}
        </tbody>
      </table>

      {data && pages > 1 && (
        <nav className="pager">
          <button disabled={page === 1} onClick={() => setPage(page - 1)}>
            Previous
          </button>
          <span>
            {page} of {pages} · {data.total} customers
          </span>
          <button disabled={page === pages} onClick={() => setPage(page + 1)}>
            Next
          </button>
        </nav>
      )}
    </div>
  );
}