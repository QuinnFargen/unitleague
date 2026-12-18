import Link from "next/link";

export default function SignInPrompt({ what, next }) {
  return (
    <p className="callout">
      <Link href={`/sign-in?next=${next}`}>Sign in</Link> to see {what}.
    </p>
  );
}
