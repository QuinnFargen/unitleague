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
            <svg aria-hidden="true" width="16" height="19" viewBox="0 0 814 1000" fill="currentColor">
              <path d="M788 341c-6 4-108 62-108 190 0 148 130 200 134 202-1 3-21 72-69 142-43 62-88 124-156 124s-86-40-165-40c-77 0-104 41-166 41s-106-57-156-127C44 791 0 671 0 557c0-183 119-280 236-280 62 0 114 41 153 41 37 0 95-43 166-43 27 0 124 2 188 66zM554 158c29-35 50-83 50-131 0-7-1-13-2-19-47 2-103 32-137 71-27 30-52 78-52 127 0 7 1 15 2 17 3 1 8 1 13 1 42 0 95-28 126-66z" />
            </svg>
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
