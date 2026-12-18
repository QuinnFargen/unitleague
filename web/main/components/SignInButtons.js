"use client";

import { useEffect, useRef, useState } from "react";
import Script from "next/script";
import { useRouter } from "next/navigation";
import { signIn } from "@/app/actions";

const GOOGLE_CLIENT_ID = process.env.NEXT_PUBLIC_GOOGLE_CLIENT_ID;
const APPLE_SERVICES_ID = process.env.NEXT_PUBLIC_APPLE_SERVICES_ID;
const APPLE_REDIRECT_URI = process.env.NEXT_PUBLIC_APPLE_REDIRECT_URI;

export default function SignInButtons({ next = "/profile" }) {
  const router = useRouter();
  const googleRef = useRef(null);
  const [googleReady, setGoogleReady] = useState(false);
  const [appleReady, setAppleReady] = useState(false);
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);

  async function finish(args) {
    setBusy(true);
    setError(null);
    const res = await signIn(args);
    if (res?.error) {
      setError(res.error);
      setBusy(false);
      return;
    }
    router.push(next);
    router.refresh(); // re-render the layout so the header shows the username
  }

  useEffect(() => {
    if (!googleReady || !GOOGLE_CLIENT_ID || !googleRef.current) return;
    window.google.accounts.id.initialize({
      client_id: GOOGLE_CLIENT_ID,
      callback: (r) => finish({ provider: "google", idToken: r.credential }),
    });
    window.google.accounts.id.renderButton(googleRef.current, { theme: "outline", size: "large", width: 280, text: "signin_with" });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [googleReady]);

  useEffect(() => {
    if (!appleReady || !APPLE_SERVICES_ID) return;
    window.AppleID.auth.init({ clientId: APPLE_SERVICES_ID, scope: "name email", redirectURI: APPLE_REDIRECT_URI, usePopup: true });
  }, [appleReady]);

  async function apple() {
    try {
      const r = await window.AppleID.auth.signIn();
      // Apple sends the name only on the first authorization.
      const n = r.user?.name;
      await finish({
        provider: "apple",
        idToken: r.authorization.id_token,
        name: n ? [n.firstName, n.lastName].filter(Boolean).join(" ") : null,
        email: r.user?.email ?? null,
      });
    } catch (e) {
      if (e?.error !== "popup_closed_by_user") setError("Apple sign-in failed. Please try again.");
    }
  }

  return (
    <div className="sign-in-buttons">
      {GOOGLE_CLIENT_ID ? (
        <>
          <Script src="https://accounts.google.com/gsi/client" onReady={() => setGoogleReady(true)} />
          <div ref={googleRef} />
        </>
      ) : (
        <p className="tagline">Google sign-in isn't configured.</p>
      )}

      {APPLE_SERVICES_ID ? (
        <>
          <Script
            src="https://appleid.cdn-apple.com/appleauth/static/jsapi/appleid/1/en_US/appleid.auth.js"
            onReady={() => setAppleReady(true)}
          />
          <button type="button" className="btn btn-apple" onClick={apple} disabled={!appleReady || busy}>
            Sign in with Apple
          </button>
        </>
      ) : (
        <p className="tagline">Apple sign-in isn't configured.</p>
      )}

      {error && <p className="error" role="alert">{error}</p>}
    </div>
  );
}
