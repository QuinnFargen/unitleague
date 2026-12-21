import Link from "next/link";
import OddsTable from "@/components/OddsTable";
import LeagueTable from "@/components/LeagueTable";
import { getTodayOdds } from "@/lib/api";

const TOP_BETS = 8;

const FEATURES = [
  { title: "Fake units, real standings", body: "You start each league's Open with 100 units. No deposits, no cash value, no real money ever." },
  { title: "Syndicates", body: "Start a league with friends or join a public one. Everyone gets the same starting units; best balance wins." },
  { title: "Real odds", body: "Picks use the best real sportsbook prices for NBA, NFL, MLB, NHL and college games." },
  { title: "Juice", body: "Add enhancements to your runner that boost odds, stakes or payouts. Juice that works for you, not the book." },
];

export default async function Home() {
  const games = await getTodayOdds().catch(() => null);

  return (
    <main>
      <h1>Bet on sports without betting your money.</h1>
      <p className="tagline">
        UNIT League is a fantasy alternative to sports betting: make picks at real odds with fake units,
        compete with friends in syndicates, and learn how the betting business actually works.
      </p>
      <p className="hero-actions">
        <Link href="/sign-in" className="btn btn-primary">Get started</Link>
        <Link href="/download" className="btn btn-outline">Get the iPhone app</Link>
        <Link href="/learn/about" className="btn btn-outline">How it works</Link>
      </p>

      <div className="card-grid">
        {FEATURES.map((f) => (
          <div key={f.title} className="card">
            <h3>{f.title}</h3>
            <p>{f.body}</p>
          </div>
        ))}
      </div>

      <h2>Today's top bets</h2>
      {games ? <OddsTable games={games.slice(0, TOP_BETS)} /> : <p className="error">Could not load today's odds.</p>}
      {games?.length > TOP_BETS && <p><Link href="/pick">See all {games.length} games →</Link></p>}

      <h2>Leagues</h2>
      <LeagueTable />
    </main>
  );
}
