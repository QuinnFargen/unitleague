import { redirect } from "next/navigation";

// Signing in creates the account on first use, so there's no separate sign-up.
export default function Page() {
  redirect("/sign-in");
}
