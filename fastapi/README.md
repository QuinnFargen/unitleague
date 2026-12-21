# UNIT League API

FastAPI service behind `https://api.unitleague.com`. The iOS app, `unitleague.com` and `admin.unitleague.com` all read from it.

## Shape of the API

- **`GET /mart/*`**: public reads from the dbt `mart` tables (leagues, teams, games, prices, syndicates, runners, transactions).
- **`/odd/*`**: writes to the app-owned `odd` tables (bettors, syndicates, runners, picks, parlays, Juice), plus a few reads from `odd` views.
- Interactive docs at `/docs`; the spec at `/openapi.json` powers the admin site's API explorer.

The API writes raw rows; grading and balances are computed by dbt (`mart.txn`, `mart.runner`). A pick shows as won or lost only after the next dbt run. See [`docs/GAME_RULES.md`](../docs/GAME_RULES.md) for the rules those tables implement.

Connects to a remote [Neon](https://neon.tech) serverless PostgreSQL database. To run it against a local Postgres instead, see [`local/`](local/). Tests live in [`tests/`](tests/) (`pytest` from this folder).

## Setup

Create a `.env` file in this directory:

```
DATABASE_URL=postgresql+psycopg://user:password@ep-xxx-pooler.us-east-2.aws.neon.tech/dbname?sslmode=require
```

Every write route requires `Authorization: Bearer <session token>`. Session tokens are signed with a secret only the API knows; set it (and never commit it):

```
SESSION_SECRET=...   # python -c "import secrets; print(secrets.token_urlsafe(48))"
APPLE_CLIENT_ID=Quinn.unitleagueios   # bundle id Apple identity tokens must be issued for
```

Without `SESSION_SECRET`, sign-in and every write return 503. Rotating it signs everyone out.

For account deletion to revoke Sign in with Apple tokens, also set (values from the Apple Developer portal → Keys; never commit the `.p8`):

```
APPLE_TEAM_ID=XXXXXXXXXX
APPLE_KEY_ID=XXXXXXXXXX
APPLE_CLIENT_ID=Quinn.unitleagueios
APPLE_PRIVATE_KEY_PATH=/run/secrets/AuthKey_XXXXXXXXXX.p8   # or APPLE_PRIVATE_KEY="-----BEGIN PRIVATE KEY-----\n..."
```

Without them, deletion still works but `apple_token_revoked` is `false`.

Use the **pooler** endpoint from your Neon project dashboard (the `-pooler` variant) for best performance.

## Run

```bash
docker compose up --build
```

API available at `http://localhost:8000`.

## Endpoints

Interactive docs: `/docs` (Swagger) and `/openapi.json`, which the admin site's API explorer reads.

### Auth

The app sends the `identityToken` from Sign in with Apple to `POST /odd/bettor`. The API verifies it against Apple's JWKS (`iss` = `https://appleid.apple.com`, `aud` = `APPLE_CLIENT_ID`, `exp`), keys the bettor on its `sub`, and returns the bettor with a `session_token` (HS256 JWT, 90 days). The app keeps it in the Keychain and sends it on every write; `POST /odd/bettor/signin` returns a fresh one on each launch.

Write routes resolve the caller from the token (`auth.CurrentBettor`). A `bettor_id` in the path or body must match it (403 otherwise), txns and runners can only be changed by their owner, and syndicate edits need an active admin. A missing, invalid, or expired token, or one for a deleted bettor, gets 401. GET routes stay public.

### Read (GET): `routers/mart.py`, `routers/txn.py`, `routers/enhancement.py`

All query params are optional filters.

| Path | Query params | Returns |
|---|---|---|
| `/mart/league` | — | Leagues with season status (`preseason`, `regular season`, `playoffs`, `offseason`), the newest Open (`open_syndicate_id`) and whether it is running (`is_open`) |
| `/mart/league_game_dates` | `league_id` | Dates that have games |
| `/mart/season` | `league_id`, `active` | Seasons |
| `/mart/week` | `season_id`, `league_id` | Weeks |
| `/mart/team` | `league_id`, `team_id`, `conf`, `color`, `region`, `category`, `mascot` | Teams |
| `/mart/team_season` | `league_id`, `team_id`, `yr`, `conf`, `color`, `region`, `category` | Team season records |
| `/mart/team_odds_recent` | `league_id`, `team_id`, `yr`, `conf`, `color`, `region`, `category` | Recent results against the line |
| `/mart/game` | `game_dt`, `league_id` | Games with scores, winner, margin, total |
| `/mart/sched` | `team_id`, `league_id`, `yr`, `opp_conf`, `opp_color`, `opp_region`, `opp_mascot`, `limit` | A team's schedule |
| `/mart/game_oddbest` | `game_id`, `game_dt`, `league_id` | Best active price per game (ML, SPR, O/U) with post-game win flags |
| `/mart/game_oddall` | `game_id` | Every bookmaker's price for a game |
| `/mart/bettor` | `bettor_id` | Bettor summary |
| `/mart/bettor_league` | `bettor_id` | Bettor results by league |
| `/mart/syndicate` | `syndicate_id`, `bettor_id`, `is_open` | Syndicates, one row each; `sort_order` only with `bettor_id`. Never returns the password; the join code only for public syndicates or to an active member (optional bearer token) |
| `/mart/syndicate/public` | `bettor_id`, `league_id` | Public syndicates to browse (not Opens) |
| `/mart/runner` | `syndicate_id`, `bettor_id`, `competition` (default true) | Runners with balances. With `bettor_id` and `competition`, every runner in that bettor's syndicates |
| `/mart/txn` | `bettor_id`, `syndicate_id`, `game_id` | Graded transactions |
| `/mart/txn/bets` | `bettor_id`, `syndicate_id` | Bet history |
| `/odd/txn` | `bettor_id`, `syndicate_id`, `game_id` | Open (today or later, not canceled) transactions |
| `/odd/enhancement` | `enhancement_type`, `active` (default true) | The Juice catalogue |
| `/odd/enhance_options` | `syndicate_id`, `bettor_id` | Juice options currently offered |
| `/odd/enhanced` | `bettor_id`, `syndicate_id` | Owned enhancements |
| `/odd/enhanced/runner/{runner_id}` | `enhancement_type` | A runner's active enhancements |

### Write: all except `POST /odd/bettor` need a bearer token

| Method | Path | Body | Description |
|---|---|---|---|
| POST | `/odd/bettor` | `identity_token`, `apple_email?`, `apple_name?` | Sign in with Apple: create or update the bettor for the verified `sub`; returns the bettor plus `session_token` |
| POST | `/odd/bettor/signin` | — | Update last login; returns the bettor plus a refreshed `session_token` |
| PATCH | `/odd/bettor/{bettor_id}/profile` | `profile_name?`, `symbol?`, `color?` | Update the bettor's display profile |
| DELETE | `/odd/bettor/{bettor_id}` | `authorization_code?` | Delete the bettor and all their txns, parlays, runners and enhancements; revoke their Apple token (code is a fresh Sign in with Apple `authorizationCode`, and its `sub` must match). Syndicates they admin pass to the longest-standing remaining member, or are deleted if no one else is active |
| POST | `/odd/syndicate` | `bettor_id`, `name`, `league_id`, `description?`, `is_public?`, `password?`, `max_runner?`, `start_units?`, `config?`, `syndicate_type?`, `symbol?`, `color?` | Create a syndicate; the creator is added as admin runner |
| POST | `/odd/syndicate/join/{code}` | `bettor_id`, `password?` | Join by code; checks password and capacity. For an Open: logs the season on the bettor and grants 100 units; 409 if it's over or already joined |
| PATCH | `/odd/syndicate/{syndicate_id}` | `name?`, `description?`, `symbol?`, `color?`, `config?`, `max_runner?`, `start_units?` | Update a syndicate (admin only) |
| PATCH | `/odd/syndicate/{syndicate_id}/start` | `bettor_id`, `paid_count?` | Start the syndicate (admin only): gives each runner `start_units` and spends one `prepaid_syndicates` per free runner; 402 unless `paid_count` equals the number of free runners with none left |
| PUT | `/odd/runner/order` | `bettor_id`, `syndicate_ids` | Set the order of the bettor's syndicate tabs; omitted ones are hidden |
| PATCH | `/odd/runner/{runner_id}` | `profile_name?`, `symbol?`, `color?` | Update a runner's profile in one syndicate |
| POST | `/odd/txn` | `bettor_id`, `syndicate_id`, `bet_hash`, `unit`, `price`, `game_dt?`, `unit_enhanced?`, `price_enhanced?` | Place a straight bet; 403 unless the bettor is an active runner in the syndicate |
| POST | `/odd/parlay` | `bettor_id`, `syndicate_id`, `unit`, `legs[]` (`bet_hash`, `price`, `price_enhanced?`), `game_dt?`, `unit_enhanced?` | Place a parlay; price = product of leg prices; same runner check |
| PATCH | `/odd/txn/{txn_id}/cancel` | — | Cancel your own pick |
| POST | `/odd/enhanced` | `bettor_id`, `syndicate_id`, `runner_id`, `enhancement_id`, `option_hash`, `team_id?`, `level?`, `sell_enhanced_id?` | Take a Juice option. At the syndicate's `max_active_edges`, a new Edge needs `sell_enhanced_id` |

## Layout

| File | Purpose |
|---|---|
| `main.py` | App and router registration |
| `db.py` | SQLAlchemy engine from `DATABASE_URL` |
| `auth.py` | Session tokens, `CurrentBettor` / `ViewerBettor` dependencies |
| `apple.py` | Apple identity-token verification and token revocation |
| `routers/` | `mart`, `bettor`, `syndicate`, `txn`, `enhancement` |
| `schemas/` | Pydantic request bodies |
