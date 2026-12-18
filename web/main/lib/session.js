import { cookies } from "next/headers";
import { apiGet } from "@/lib/api";

export const SESSION_COOKIE = "ul_session";

// { bettorId, token, name } from the httpOnly session cookie, or null when signed out.
export async function getSession() {
  const raw = (await cookies()).get(SESSION_COOKIE)?.value;
  if (!raw) return null;
  try {
    const s = JSON.parse(raw);
    return s.bettorId && s.token ? s : null;
  } catch {
    return null;
  }
}

// The signed-in bettor's mart.bettor row plus a display name, or null.
export async function getBettor() {
  const session = await getSession();
  if (!session) return null;
  const [row] = await apiGet(`/mart/bettor?bettor_id=${session.bettorId}`).catch(() => []);
  return { ...row, ...session, name: row?.profile_name || session.name || "Bettor" };
}
