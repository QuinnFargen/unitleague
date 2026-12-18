export const fmtUnits = (u) => Number(u).toFixed(2);
export const fmtPrice = (p) => (p == null ? "—" : Number(p).toFixed(2));
export const fmtPoints = (p) => (p == null ? "" : p > 0 ? `+${p}` : `${p}`);
export const fmtTime = (ts) =>
  new Date(ts).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "America/New_York", timeZoneName: "short" });
