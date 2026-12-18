import Link from "next/link";
import { redirect } from "next/navigation";
import SignOutButton from "@/components/SignOutButton";
import { getBettor } from "@/lib/session";
import { LEARN_SECTIONS } from "@/lib/learn";
import { fmtUnits } from "@/lib/format";

export const metadata = { title: "Profile" };

export default async function Page() {
  const bettor = await getBettor();
  if (!bettor) redirect("/sign-in?next=/profile");

  return (
    <main>
      <h1>{bettor.name}</h1>
      <table className="compare">
        <tbody>
          <tr><td>Career balance</td><td>{fmtUnits(bettor.career_balance ?? 0)} units</td></tr>
          <tr><td>Favorite team</td><td>{bettor.favorite_team_abbr ?? "—"}</td></tr>
        </tbody>
      </table>
      <p className="tagline">Edit your name, symbol and favorite team in the app for now.</p>

      <h2>Learn</h2>
      <ul>
        {LEARN_SECTIONS.map(({ href, label }) => <li key={href}><Link href={href}>{label}</Link></li>)}
      </ul>

      <h2>Account</h2>
      <p><SignOutButton /></p>
      <p><Link href="/delete-account">Delete account</Link></p>
    </main>
  );
}
