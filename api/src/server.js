import express from "express";
import cors from "cors";
import { query } from "./db.js";

const app = express();
const PORT = process.env.PORT || 4000;

app.use(cors());
app.use(express.json());

const wrap = (fn) => (req, res, next) => fn(req, res).catch(next);

/** Most recent score_date in the mart - the default view. */
async function latestDate() {
  const { rows } = await query("SELECT MAX(score_date) AS d FROM loan_offers");
  return rows[0]?.d ?? null;
}

app.get("/api/health", wrap(async (_req, res) => {
  await query("SELECT 1");
  res.json({ status: "ok" });
}));

/** Every run date available, newest first. */
app.get("/api/dates", wrap(async (_req, res) => {
  const { rows } = await query(`
    SELECT score_date, COUNT(*)::int AS offer_count
    FROM loan_offers
    GROUP BY score_date
    ORDER BY score_date DESC
  `);
  res.json(rows);
}));

/** Book-level totals plus the band breakdown for one run date. */
app.get("/api/summary", wrap(async (req, res) => {
  const date = req.query.date || (await latestDate());
  if (!date) return res.json({ date: null, totals: null, bands: [] });

  const totals = await query(`
    SELECT
      COUNT(*)::int                                        AS scored,
      COUNT(*) FILTER (WHERE approved)::int                AS approved,
      COUNT(*) FILTER (WHERE knocked_out)::int             AS knocked_out,
      ROUND(AVG(credit_score), 1)                          AS avg_score,
      COALESCE(SUM(sanctioned_amount), 0)                  AS total_sanctioned,
      COALESCE(ROUND(AVG(sanctioned_amount)
               FILTER (WHERE approved)), 0)                AS avg_offer
    FROM loan_offers WHERE score_date = $1
  `, [date]);

  const bands = await query(`
    SELECT risk_band,
           COUNT(*)::int                       AS count,
           ROUND(AVG(credit_score), 1)         AS avg_score,
           COALESCE(SUM(sanctioned_amount), 0) AS sanctioned
    FROM loan_offers WHERE score_date = $1
    GROUP BY risk_band
  `, [date]);

  res.json({ date, totals: totals.rows[0], bands: bands.rows });
}));

/** Paginated, filterable offer ledger. */
app.get("/api/offers", wrap(async (req, res) => {
  const date = req.query.date || (await latestDate());
  const { band, status, q } = req.query;
  const limit = Math.min(Number(req.query.limit) || 25, 100);
  const page = Math.max(Number(req.query.page) || 1, 1);

  // Filters are built as parameterised fragments - never string
  // interpolation, or `q` becomes an injection vector.
  const where = ["score_date = $1"];
  const params = [date];

  if (band && band !== "ALL") {
    params.push(band);
    where.push(`risk_band = $${params.length}`);
  }
  if (status === "approved") where.push("approved = true");
  if (status === "declined") where.push("approved = false");

  if (q) {
    params.push(`%${q}%`);
    where.push(`(customer_id ILIKE $${params.length} OR full_name ILIKE $${params.length})`);
  }

  const clause = `WHERE ${where.join(" AND ")}`;

  const count = await query(
    `SELECT COUNT(*)::int AS total FROM loan_offers ${clause}`, params);

  params.push(limit, (page - 1) * limit);
  const rows = await query(`
    SELECT customer_id, full_name, city, age, monthly_income, employment_type,
           emi_bounce_count, emi_bounce_rate, salary_credit_months,
           txn_count_90d, kyc_completed, loan_calculator_views,
           credit_score, risk_band, knocked_out, approved,
           sanctioned_amount, interest_rate, decision_reason
    FROM loan_offers ${clause}
    ORDER BY credit_score DESC, customer_id
    LIMIT $${params.length - 1} OFFSET $${params.length}
  `, params);

  res.json({
    date,
    total: count.rows[0].total,
    page,
    limit,
    offers: rows.rows,
  });
}));

/** One customer's full record, plus their score history across run dates. */
app.get("/api/offers/:customerId", wrap(async (req, res) => {
  const date = req.query.date || (await latestDate());
  const detail = await query(
    "SELECT * FROM loan_offers WHERE score_date = $1 AND customer_id = $2",
    [date, req.params.customerId]);

  if (!detail.rows.length) return res.status(404).json({ error: "Not found" });

  const history = await query(`
    SELECT score_date, credit_score, risk_band, approved, sanctioned_amount
    FROM loan_offers WHERE customer_id = $1 ORDER BY score_date
  `, [req.params.customerId]);

  res.json({ offer: detail.rows[0], history: history.rows });
}));

/** Data quality metrics emitted by the pipeline. */
app.get("/api/metrics", wrap(async (req, res) => {
  const date = req.query.date || (await latestDate());
  const { rows } = await query(`
    SELECT run_id, metric_name, metric_value, recorded_at
    FROM pipeline_metrics WHERE score_date = $1
    ORDER BY recorded_at DESC, metric_name
  `, [date]);
  res.json(rows);
}));

app.use((err, _req, res, _next) => {
  console.error(err);
  res.status(500).json({ error: "Internal server error" });
});

app.listen(PORT, () => console.log(`CreditFlow API on http://localhost:${PORT}`));