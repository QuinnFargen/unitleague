import SignInPrompt from "@/components/SignInPrompt";
import { apiGet } from "@/lib/api";
import { getSession } from "@/lib/session";
import { fmtUnits } from "@/lib/format";

export const metadata = { title: "Syndicate" };

export default async function Page() {
  const session = await getSession();
  const [mine, open] = await Promise.all([
    session ? apiGet(`/mart/syndicate?bettor_id=${session.bettorId}`, session.token).catch(() => null) : null,
    apiGet(`/mart/syndicate/public${session ? `?bettor_id=${session.bettorId}` : ""}`).catch(() => null),
  ]);
  // Syndicate 0 is the solo balance every bettor starts with, not a real league.
  const syndicates = (mine ?? []).filter((s) => s.syndicate_id !== 0);
  const standings = await Promise.all(
    syndicates.map((s) => apiGet(`/mart/runner?syndicate_id=${s.syndicate_id}&competition=false`).catch(() => [])),
  );

  return (
    <main>
      <h1>Syndicate</h1>
      <p className="tagline">Leagues of runners competing with the same starting units. Create and join syndicates in the app.</p>

      <h2>My syndicates</h2>
      {!session ? (
        <SignInPrompt what="your syndicates" next="/syndicate" />
      ) : mine == null ? (
        <p className="error">Could not load your syndicates.</p>
      ) : !syndicates.length ? (
        <p className="tagline">You're not in a syndicate yet.</p>
      ) : (
        syndicates.map((s, i) => (
          <section key={s.syndicate_id}>
            <h3>
              {s.name} <span className="badge">{s.syndicate_type ?? "Unit"}</span>
              {s.code && <span className="badge">Code {s.code}</span>}
            </h3>
            {s.description && <p className="tagline">{s.description}</p>}
            <table>
              <thead><tr><th>#</th><th>Runner</th><th>Balance</th></tr></thead>
              <tbody>
                {standings[i]
                  .filter((r) => r.active)
                  .sort((a, b) => b.balance - a.balance)
                  .map((r, rank) => (
                    <tr key={r.runner_id}>
                      <td>{rank + 1}</td>
                      <td>{r.bettor_id === session.bettorId ? <strong>{r.profile_name ?? "You"}</strong> : r.profile_name ?? `Runner ${r.runner_id}`}</td>
                      <td>{fmtUnits(r.balance)}</td>
                    </tr>
                  ))}
              </tbody>
            </table>
          </section>
        ))
      )}

      <h2>Open public syndicates</h2>
      {open == null ? (
        <p className="error">Could not load public syndicates.</p>
      ) : !open.length ? (
        <p className="tagline">No open public syndicates right now.</p>
      ) : (
        <table>
          <thead><tr><th>Name</th><th>Type</th><th>Runners</th><th>Start units</th><th>Code</th></tr></thead>
          <tbody>
            {open.map((s) => (
              <tr key={s.syndicate_id}>
                <td><strong>{s.name}</strong>{s.description && <><br /><span className="tagline">{s.description}</span></>}</td>
                <td>{s.syndicate_type ?? "Unit"}</td>
                <td>{s.active_runner_count}{s.max_runner ? ` / ${s.max_runner}` : ""}</td>
                <td>{s.start_units}</td>
                <td>{s.code}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </main>
  );
}
