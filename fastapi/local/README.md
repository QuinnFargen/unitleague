# UnitLeague FastAPI — local

An older, single-file version of the API (`main.py`) that runs against a local Postgres. **It is behind [`../neon/`](../neon/), which is the API the app uses.** Use this only to poke at a local database.

Differences from `neon/`:

- **No auth.** No session tokens; any caller can write as any `bettor_id`. Never expose it publicly.
- Bettors are created from a raw `apple_sub` (no Apple token verification).
- No Juice (`/odd/enhance*`), syndicate start, runner profile/order, account deletion, or most of the newer `/mart/*` reads.
- Straight bets and parlays don't accept `unit_enhanced` / `price_enhanced`.

## Run

Create `.env` here:

```
DATABASE_URL=postgresql://postgres:postgres@postgres:5432/unitleague
```

```bash
docker compose up --build
```

This starts Postgres 16 and the API at `http://localhost:8000` (`/docs` for Swagger). The database starts empty: apply the DDL and seeds with `scripts/apply_db.sh --env local` and `scripts/load_seed.sh --env local`, then run dbt (see [`dbt/README.md`](../../dbt/README.md)).

[`../testlocal.py`](../testlocal.py) is a manual smoke test for the syndicate and profile endpoints.

## Endpoints

| Method | Path | Notes |
|---|---|---|
| GET | `/mart/league` | |
| GET | `/mart/team` | `league_id`, `team_id` |
| GET | `/mart/game` | `game_dt`, `league_id` |
| GET | `/mart/sched` | `team_id`, `league_id`, `yr` |
| GET | `/mart/game_oddbest` | `game_id`, `game_dt`, `league_id` |
| GET | `/mart/game_oddall` | `game_id` |
| GET | `/mart/txn` | `bettor_id`, `syndicate_id`, `game_id` |
| GET | `/mart/syndicate` | `syndicate_id`, `bettor_id` (filtering by `syndicate_id` is known to 500) |
| GET | `/mart/runner` | `syndicate_id` |
| GET | `/odd/txn` | `bettor_id`, `syndicate_id` |
| POST | `/odd/bettor` | `apple_sub`, `apple_email?`, `apple_name?`, `apple_refresh_token?` |
| POST | `/odd/bettor/signin` | `bettor_id?` or `apple_sub?` |
| PATCH | `/odd/bettor/{bettor_id}/profile` | `profile_name?`, `symbol?`, `color?` |
| POST | `/odd/syndicate` | `bettor_id`, `name`, `description?`, `is_public?`, `password?`, `max_runner?` |
| POST | `/odd/syndicate/join/{code}` | `bettor_id`, `password?` |
| PATCH | `/odd/syndicate/{syndicate_id}` | `name?`, `symbol?`, `color?` |
| POST | `/odd/txn` | `bettor_id`, `syndicate_id`, `bet_hash`, `unit`, `price`, `game_dt?` |
| POST | `/odd/parlay` | `bettor_id`, `syndicate_id`, `unit`, `legs[]`, `game_dt?` |
| PATCH | `/odd/txn/{txn_id}/cancel` | |

For what each endpoint returns, see the matching row in [`../neon/README.md`](../neon/README.md).
