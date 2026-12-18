import Link from "next/link";
import LeagueTable from "@/components/LeagueTable";
import { apiGet, getLeagues } from "@/lib/api";

export const metadata = { title: "Research" };

export default async function Page({ searchParams }) {
  const { league } = await searchParams;
  if (!league) {
    return (
      <main>
        <h1>Research</h1>
        <p className="tagline">Pick a league to see this season's team records.</p>
        <LeagueTable />
      </main>
    );
  }

  const leagues = await getLeagues().catch(() => []);
  const l = leagues.find((x) => String(x.league_id) === league);
  const teams = l
    ? await apiGet(`/mart/team_season?league_id=${l.league_id}`).catch(() => null)
    : [];
  const current = (teams ?? [])
    .filter((t) => t.season_id === l.current_season_id)
    .sort((a, b) => b.win_pct - a.win_pct);

  return (
    <main>
      <p><Link href="/research">← All leagues</Link></p>
      <h1>{l?.name ?? "League not found"}</h1>
      {teams == null ? (
        <p className="error">Could not load teams.</p>
      ) : !current.length ? (
        <p className="tagline">No records for the current season yet.</p>
      ) : (
        <div className="table-scroll">
          <table>
            <thead><tr><th>Team</th><th>Conf</th><th>W</th><th>L</th><th>Win %</th><th>Last 10</th></tr></thead>
            <tbody>
              {current.map((t) => (
                <tr key={t.team_id}>
                  <td><strong>{t.abbr}</strong></td>
                  <td>{t.conf ?? "—"}</td>
                  <td>{t.wins}</td>
                  <td>{t.losses}</td>
                  <td>{(t.win_pct ?? 0).toFixed(3)}</td>
                  <td>{t.last_10_str ?? "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </main>
  );
}
