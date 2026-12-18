"use server";

import { cookies } from "next/headers";
import { apiPost } from "@/lib/api";
import { SESSION_COOKIE } from "@/lib/session";

const MAX_AGE = 90 * 24 * 3600; // matches the API's session token TTL

// Exchange a Google or Apple ID token for an API session and store it in an httpOnly cookie.
// The API verifies the token; nothing here is trusted on its own.
export async function signIn({ provider, idToken, name, email }) {
  if (typeof idToken !== "string" || !idToken) return { error: "Missing sign-in token." };
  let bettor;
  try {
    bettor = provider === "google"
      ? await apiPost("/odd/bettor/google", { id_token: idToken })
      : await apiPost("/odd/bettor", { identity_token: idToken, apple_name: name || null, apple_email: email || null });
  } catch {
    return { error: "Sign-in failed. Please try again." };
  }
  const session = {
    bettorId: bettor.bettor_id,
    token: bettor.session_token,
    name: bettor.profile_name || bettor.google_name || bettor.apple_name || "Bettor",
  };
  (await cookies()).set(SESSION_COOKIE, JSON.stringify(session), {
    httpOnly: true,
    secure: process.env.NODE_ENV === "production",
    sameSite: "lax",
    path: "/",
    maxAge: MAX_AGE,
  });
  return { ok: true };
}

export async function signOut() {
  (await cookies()).delete(SESSION_COOKIE);
}
