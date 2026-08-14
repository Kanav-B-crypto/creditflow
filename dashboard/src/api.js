const json = async (url) => {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return res.json();
};

export const getDates = () => json("/api/dates");
export const getSummary = (date) => json(`/api/summary?date=${date}`);
export const getMetrics = (date) => json(`/api/metrics?date=${date}`);

export const getOffers = ({ date, band, status, q, page = 1 }) => {
  const params = new URLSearchParams({ date, page });
  if (band && band !== "ALL") params.set("band", band);
  if (status && status !== "ALL") params.set("status", status);
  if (q) params.set("q", q);
  return json(`/api/offers?${params}`);
};

export const getOffer = (id, date) => json(`/api/offers/${id}?date=${date}`);