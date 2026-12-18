import Link from "next/link";
import { redirect } from "next/navigation";
import SignInButtons from "@/components/SignInButtons";
import { getSession } from "@/lib/session";

export const metadata = { title: "Sign in" };

export default async function Page({ searchParams }) {
  const { next } = await searchParams;
  // Only same-site paths, so ?next= can't send a bettor off-site.
  const dest = typeof next === "string" && next.startsWith("/") && !next.startsWith("//") ? next : "/profile";
  if (await getSession()) redirect(dest);

  return (
    <main>
      <h1>Sign in</h1>
      <p className="tagline">
        Use the same account as the app. Signing in for the first time creates your bettor with 100 starting units.
      </p>
      <SignInButtons next={dest} />
      <p className="tagline">
        By signing in you agree to the <Link href="/terms">Terms</Link> and <Link href="/privacy">Privacy Policy</Link>.
      </p>
    </main>
  );
}
