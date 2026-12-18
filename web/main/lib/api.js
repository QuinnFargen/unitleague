const API_URL = process.env.API_URL ?? "https://api.unitleague.com";

export async function getLeagues() {
  const res = await fetch(`${API_URL}/mart/league`, { next: { revalidate: 300 } });
  if (!res.ok) throw new Error(`GET /mart/league failed: ${res.status}`);
  return res.json();
}

// GET an API path. Signed-in reads pass the session token and skip the shared cache.
export async function apiGet(path, token) {
  const res = await fetch(`${API_URL}${path}`, token
    ? { headers: { Authorization: `Bearer ${token}` }, cache: "no-store" }
    : { next: { revalidate: 60 } });
  if (!res.ok) throw new Error(`GET ${path} failed: ${res.status}`);
  return res.json();
}

export async function apiPost(path, body) {
  const res = await fetch(`${API_URL}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    cache: "no-store",
  });
  if (!res.ok) throw new Error(`POST ${path} failed: ${res.status}`);
  return res.json();
}

// Today's games with their best price per side, soonest first.
export async function getTodayOdds(leagueId) {
  // shortcut: "today" is the US Eastern date, which matches most games; per-user time zones later.
  const today = new Date().toLocaleDateString("en-CA", { timeZone: "America/New_York" });
  const league = leagueId ? `&league_id=${Number(leagueId)}` : "";
  const games = await apiGet(`/mart/game_oddbest?game_dt=${today}${league}`);
  return games.sort((a, b) => a.game_ts.localeCompare(b.game_ts));
}
