import Link from "next/link";
import OddsTable from "@/components/OddsTable";
import SignInPrompt from "@/components/SignInPrompt";
import { apiGet, getLeagues, getTodayOdds } from "@/lib/api";
import { getSession } from "@/lib/session";
import { fmtPoints, fmtPrice, fmtUnits } from "@/lib/format";

export const metadata = { title: "Pick" };

export default async function Page({ searchParams }) {
  const { league } = await searchParams;
  const session = await getSession();
  const [games, leagues, bets] = await Promise.all([
    getTodayOdds(league).catch(() => null),
    getLeagues().catch(() => []),
    session ? apiGet(`/mart/txn/bets?bettor_id=${session.bettorId}`, session.token).catch(() => null) : null,
  ]);
  const active = bets?.filter((b) => b.won == null) ?? [];

  return (
    <main>
      <h1>Pick</h1>
      <p className="tagline">Today's best prices. Placing picks on the web is coming; use the app for now.</p>

      <nav className="section-filter" aria-label="League">
        <Link href="/pick" aria-current={!league ? "page" : undefined}>All</Link>
        {leagues.map((l) => (
          <Link key={l.league_id} href={`/pick?league=${l.league_id}`} aria-current={league == l.league_id ? "page" : undefined}>
            {l.abbr}
          </Link>
        ))}
      </nav>

      <h2>Today's odds</h2>
      {games ? <OddsTable games={games} /> : <p className="error">Could not load odds.</p>}

      <h2>Active bets</h2>
      {!session ? (
        <SignInPrompt what="your active bets" next="/pick" />
      ) : bets == null ? (
        <p className="error">Could not load your bets.</p>
      ) : !active.length ? (
        <p className="tagline">No active bets.</p>
      ) : (
        <table>
          <thead><tr><th>Date</th><th>Game</th><th>Bet</th><th>Price</th><th>Units</th></tr></thead>
          <tbody>
            {active.map((b) => (
              <tr key={b.txn_id}>
                <td>{b.game_dt}</td>
                <td>{b.away} @ {b.home}</td>
                <td>{b.txn_type === "parlay" ? "Parlay leg: " : ""}{b.bet_type} {b.team ?? ""} {fmtPoints(b.points)}</td>
                <td>{fmtPrice(b.price_enhanced ?? b.price)}</td>
                <td>{fmtUnits(b.unit_enhanced ?? b.unit)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </main>
  );
}
