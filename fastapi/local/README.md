# UnitLeague FastAPI — local

Runs the API in [`../`](../) against a local Postgres 16 instead of Neon. Same code, same auth; only the database changes.

## Run

Create `.env` here with the auth settings from [`../README.md`](../README.md#setup) (at least `SESSION_SECRET`). `DATABASE_URL` and `DB_SSLMODE=disable` are set by the compose file.

```bash
docker compose up --build
```

This starts Postgres and the API at `http://localhost:8000` (`/docs` for Swagger), with code reload from `../`. The database starts empty: apply the DDL and seeds with `scripts/apply_db.sh --env local` and `scripts/load_seed.sh --env local`, then run dbt (see [`dbt/README.md`](../../dbt/README.md)).

[`../tests/testlocal.py`](../tests/testlocal.py) is a manual smoke test for the syndicate and profile endpoints (`BASE_URL=http://localhost:8000 python tests/testlocal.py`).
