import SignInPrompt from "@/components/SignInPrompt";
import { apiGet } from "@/lib/api";
import { getSession } from "@/lib/session";

export const metadata = { title: "Juice" };

const TYPES = { clv: "CLV", team: "Team", edge: "Edge" };

export default async function Page() {
  const session = await getSession();
  const [catalog, mine, syndicates] = await Promise.all([
    apiGet("/odd/enhancement").catch(() => null),
    session ? apiGet(`/odd/enhanced?bettor_id=${session.bettorId}`, session.token).catch(() => null) : null,
    session ? apiGet(`/mart/syndicate?bettor_id=${session.bettorId}`, session.token).catch(() => []) : [],
  ]);
  const syndicateName = Object.fromEntries(syndicates.map((s) => [s.syndicate_id, s.name]));

  return (
    <main>
      <h1>Juice</h1>
      <p className="tagline">
        Enhancements you add to a runner that change odds, stakes or payouts. Add Juice in the app.
      </p>

      <h2>My Juice</h2>
      {!session ? (
        <SignInPrompt what="your Juice" next="/juice" />
      ) : mine == null ? (
        <p className="error">Could not load your Juice.</p>
      ) : !mine.length ? (
        <p className="tagline">No Juice yet.</p>
      ) : (
        <table>
          <thead><tr><th>Syndicate</th><th>Type</th><th>Name</th><th>Level</th></tr></thead>
          <tbody>
            {mine.map((e, i) => (
              <tr key={i}>
                <td>{syndicateName[e.syndicate_id] ?? e.syndicate_id}</td>
                <td>{TYPES[e.enhancement_type] ?? e.enhancement_type}</td>
                <td>{e.name}</td>
                <td>{e.level ?? "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {catalog == null ? (
        <p className="error">Could not load the Juice catalog.</p>
      ) : (
        Object.entries(TYPES).map(([type, label]) => {
          const items = catalog.filter((e) => e.enhancement_type === type);
          return items.length ? (
            <section key={type}>
              <h2>{label} cards</h2>
              <div className="card-grid">
                {items.map((e) => (
                  <div key={e.enhancement_id} className="card">
                    <h3>{e.name}</h3>
                    <p>{e.description}</p>
                  </div>
                ))}
              </div>
            </section>
          ) : null;
        })
      )}
    </main>
  );
}
