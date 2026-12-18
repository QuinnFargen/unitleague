# UNIT League API

FastAPI service behind `https://api.unitleague.com`. The iOS app, `unitleague.com` and `admin.unitleague.com` all read from it.

| Folder | Database | Auth | Status |
|---|---|---|---|
| [`neon/`](neon/) | Neon Postgres (production) | Sign in with Apple → bearer session token on writes | **Current.** All app features |
| [`local/`](local/) | Local Postgres (Docker) | None | Older single-file copy for local experiments |

Start with [`neon/README.md`](neon/README.md): setup, environment variables, auth flow and the full endpoint list.

## Shape of the API

- **`GET /mart/*`**: public reads from the dbt `mart` tables (leagues, teams, games, prices, syndicates, runners, transactions).
- **`/odd/*`**: writes to the app-owned `odd` tables (bettors, syndicates, runners, picks, parlays, Juice), plus a few reads from `odd` views.
- Interactive docs at `/docs`; the spec at `/openapi.json` powers the admin site's API explorer.

The API writes raw rows; grading and balances are computed by dbt (`mart.txn`, `mart.runner`). A pick shows as won or lost only after the next dbt run. See [`docs/GAME_RULES.md`](../docs/GAME_RULES.md) for the rules those tables implement.

## Quick start

```bash
cd fastapi/neon
# create .env with DATABASE_URL and SESSION_SECRET (see neon/README.md)
docker compose up --build
open http://localhost:8000/docs
```
