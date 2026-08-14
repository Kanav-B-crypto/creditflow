import pg from "pg";

// node-postgres returns NUMERIC as a string to avoid float precision loss.
// Ours are money and scores, where JS floats are fine, and the frontend
// would otherwise have to parse every one of them.
pg.types.setTypeParser(1700, (v) => (v === null ? null : parseFloat(v)));

// Postgres DATE carries no timezone, but the driver builds a JS Date at
// LOCAL midnight - and toISOString() then shifts it back a day in IST.
// Keep DATE as the raw 'YYYY-MM-DD' string it already is.
pg.types.setTypeParser(1082, (v) => v);

// Same env-var-with-default pattern as src/config.py: works against the
// mapped port from the host, and against the service name from a container.
export const pool = new pg.Pool({
  host: process.env.PG_HOST || "localhost",
  port: Number(process.env.PG_PORT || 5433),
  user: process.env.PG_USER || "creditflow",
  password: process.env.PG_PASSWORD || "creditflow",
  database: process.env.PG_MART_DB || "analytics",
  max: 10,
});

export const query = (text, params) => pool.query(text, params);