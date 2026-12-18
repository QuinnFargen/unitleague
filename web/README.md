# UnitLeague Web

Two independent Next.js apps:

| Folder | Domain | Dev URL |
|--------|--------|---------|
| `main/` | `unitleague.com` | http://localhost:3000 |
| `admin/` | `admin.unitleague.com` | http://localhost:3001 |

Both read from the FastAPI service (`API_URL`, defaults to `https://api.unitleague.com`).

## Run

Requires Node 20.9+.

```bash
cd main   # or admin
npm install
npm run dev
```

## Sign-in (main)

`main/` signs bettors in with Google or Apple. The browser gets an ID token, a server action (`app/actions.js`) trades it with the API (`POST /odd/bettor/google` or `POST /odd/bettor`) for a session token, and stores that in the httpOnly `ul_session` cookie.

| Env var | Where | Value |
|---------|-------|-------|
| `NEXT_PUBLIC_GOOGLE_CLIENT_ID` | web | Google Cloud OAuth client, type "Web application"; add `http://localhost:3000` and the site to Authorized JavaScript origins |
| `NEXT_PUBLIC_APPLE_SERVICES_ID` | web | Apple Developer Services ID with Sign in with Apple, grouped with the app's App ID |
| `NEXT_PUBLIC_APPLE_REDIRECT_URI` | web | A return URL registered on that Services ID (HTTPS only, so Apple can't be tested on localhost) |
| `GOOGLE_CLIENT_ID` | API | Same Google client id |
| `APPLE_WEB_CLIENT_ID` | API | Same Apple Services ID |

Without these vars the sign-in page says the provider isn't configured.

## Deploy

Deploy each folder as its own project (e.g. Vercel root directory `web/main` and `web/admin`) and attach its domain.

Note: the admin app has no auth yet.
