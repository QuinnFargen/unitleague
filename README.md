# UNIT League

A fantasy-league alternative built on hypothetical sports bets. Friends form a **syndicate**, every **runner** gets a bankroll of fake **units (Ⓝ)**, and whoever has the most units at the end of the season wins. No real money goes in or comes out.

> **This project does not encourage real sports betting.** It exists to show how the average bettor actually does, how long parlay odds really are, and how the gaming industry makes its money, with none of the financial risk.
> - [Breaking Points: Gambling Lies](https://youtu.be/jSxZUw923gs?si=1yvXf8iRPnW27rF9)
> - [Breaking Points: Gambling Crisis](https://youtu.be/qJw7lIO9KeE?si=d7gioEkhcZUkUYmo)

Leagues covered: **NFL, NBA, NHL, MLB, CFB, CBB**.

---

## The app

<p align="center">
  <img src="docs/screenshots/picks-slate.jpg" alt="Picks tab: the day's slate of games with moneyline, spread and over/under prices" width="300">
  &nbsp;&nbsp;
  <img src="docs/screenshots/confirm-bet.jpg" alt="Confirm Bet sheet: units risked, price, return and implied probability" width="300">
</p>

| Picks: The Slate | Confirm Bet |
|---|---|
| Each game shows decimal prices for moneyline, spread and over/under, with implied probability. Colour shows favourite vs. underdog. Filter by league and date; bookmark games. | Pick the syndicate and runner, choose units, and see risked, price, return and implied odds before submitting. Juice (enhancements) can modify the price. |

The iOS app has five tabs: **Syndicate**, **Research**, **Picks**, **Juice**, **Profile**. How syndicates, picks, balances and Juice work: [**Game rules**](docs/GAME_RULES.md).

---

## Infrastructure

```mermaid
flowchart LR
    subgraph Sources
        ESPN[ESPN scoreboard API]
        ODDS[The Odds API]
        KAL[Kalshi]
        OW[OpenWeather]
    end

    subgraph Orchestration
        K[Kestra<br/>scheduled flows]
    end

    subgraph Neon["Neon Postgres"]
        ETL[(etl)] --> SRC[(src)]
        SRC --> BALL[(ball)]
        SRC --> ODD[(odd)]
        BALL --> MART[(mart)]
        ODD --> MART
        UTIL[(utility)]
    end

    DBT[dbt<br/>models + seeds]
    API[FastAPI<br/>api.unitleague.com]
    IOS[iOS app<br/>SwiftUI]
    WEB[Next.js<br/>unitleague.com]
    ADMIN[Next.js<br/>admin.unitleague.com]

    ESPN & ODDS & KAL & OW --> K --> ETL
    K -- runs daily --> DBT
    DBT -- builds --> BALL & ODD & MART
    MART & ODD --> API
    API --> IOS & WEB & ADMIN
```

| Layer | Tech | Folder | Notes |
|---|---|---|---|
| Database | PostgreSQL on [Neon](https://neon.tech) (Postgres 18 locally) | [`db/`](db/) | DDL for schemas, tables, views and functions; CSV seeds; DBML diagrams |
| Ingestion / orchestration | [Kestra](https://kestra.io) | [`kestra/`](kestra/) | Python/API pulls land in `etl.stg_*`, then load into `etl.all_*` / `src` |
| Transformation | [dbt](https://www.getdbt.com) + `dbt_utils` | [`dbt/`](dbt/) ([README](dbt/README.md)) | Builds `ball`, `odd` and `mart`; bet grading macro; enhancement seeds |
| API | FastAPI (Docker) | [`fastapi/neon/`](fastapi/neon/) | Public `GET /mart/*` reads; authenticated `/odd/*` writes |
| iOS app | SwiftUI | [`ios/`](ios/) | Sign in with Apple, session token in Keychain |
| Website | Next.js | [`web/main/`](web/main/) | Marketing, Learn pages, legal, account deletion |
| Admin | Next.js | [`web/admin/`](web/admin/) | API explorer over the OpenAPI spec |
| Local dev | Docker Compose | [`docker/`](docker/), [`fastapi/local/`](fastapi/local/) | Local Postgres + Kestra; FastAPI against local DB |
| Scripts | bash / Python | [`scripts/`](scripts/) | `apply_db.sh`, `load_seed.sh`, historical schedule seeders |

### Kestra flows

Flow names follow `{namespace}.{sport}_{source}_{type}`. Times are UTC cron.

| Flow | Schedule | What it does |
|---|---|---|
| `all_openweather_api_daily` | 10:00 daily | Game-day weather forecasts |
| `all_odds_api_daily` | 10:30 daily | Moneyline / spread / total prices from The Odds API |
| `espn_sched_future` | 10:45 daily | Upcoming schedules from ESPN |
| `base_espn_sched_backfill` | 11:00 daily | MLB results backfill |
| `basket_espn_sched_backfill` | 11:10 daily | NBA / CBB results backfill |
| `foot_espn_sched_backfill` | 11:20 daily | NFL / CFB results backfill |
| `puck_espn_sched_backfill` | 11:30 daily | NHL results backfill |
| `all_dbt_daily` | 12:00 daily | `dbt run` on the mart models and Juice options |
| `kalshi_markets` | every 6 h | Kalshi prediction-market prices |
| `foot_espn_weeks` | monthly | Football week calendar |
| `neon_backup_daily` | 02:00 daily | `pg_dump` of Neon |
| `neon_backup_cleanup` | 03:00 on the 1st | Prune old backups |

### API

Overview in [`fastapi/README.md`](fastapi/README.md); full endpoint tables in [`fastapi/neon/README.md`](fastapi/neon/README.md). In short:

- **Auth:** the app sends its Apple `identityToken` to `POST /odd/bettor`; the API verifies it and returns a 90-day HS256 session token. Every write needs `Authorization: Bearer <token>`. Reads are public.
- **Reads (`/mart/*`):** league, team, season, week, game, sched, game_oddbest, game_oddall, team_odds_recent, team_season, syndicate, runner, bettor, txn.
- **Writes (`/odd/*`):** bettor, syndicate (create / join by code / start), runner, txn (straight bet, cancel), parlay, enhanced (Juice picks).

---

## Data schemas

Six Postgres schemas, in pipeline order. Details in [`db/README.md`](db/README.md); diagrams in [`db/dbml/`](db/dbml/) (paste into [dbdiagram.io](https://dbdiagram.io)).

| Schema | Built by | Purpose |
|---|---|---|
| `etl` | Kestra | Landing zone. `stg_*` tables are truncated and reloaded each run; `all_*` tables keep every unique row. `v_fetch_*` views tell flows what still needs pulling. |
| `src` | SQL procedures | Cleaned source data, one table per provider. |
| `utility` | DDL + seeds | Calendar, weather averages, job metadata and job logs. |
| `ball` | dbt | Sports reference data and results. |
| `odd` | dbt + API writes | Prices, bettors, syndicates, bets and enhancements. |
| `mart` | dbt | Denormalised read models served by the API. |

### `src` — raw sources ([dbml](db/dbml/src.dbml))

| Table | Source |
|---|---|
| `espn_schedule` | ESPN scoreboard API (all leagues) |
| `the_odds_api` | The Odds API prices |
| `kalshi_game` | Kalshi markets |
| `weather_forecast` | OpenWeather daily forecast |
| `weather_game` | OpenWeather weather at game time |

### `ball` — sports data ([dbml](db/dbml/ball.dbml))

```mermaid
erDiagram
    league ||--o{ team : has
    league ||--o{ season : has
    season ||--o{ week : has
    league ||--o{ game : has
    team ||--o{ game : "home / away"
    game ||--|{ sched : "2 rows (one per team)"
    team ||--o{ sched : plays
    season ||--o{ sched : in
```

| Table | Grain | Key notes |
|---|---|---|
| `league` | one per league | `weather` = 1 outdoor, 0 indoor |
| `team` | one per team | `team_id` = `league_id × 10000 + …`, grouped by conference/division; lat/lon for weather |
| `season` | one per league per year | `season_id` = `league_id × 100000 + YYYY` |
| `week` | many per season | `week_id` = `season_id × 1000 + WW`; pre/post flags |
| `game` | one per game | home/away/won team, scores, ESPN `source_game_id` |
| `sched` | two per game | one row per team, with opponent, margin and total |
| `meta` | lookup | static metadata |

### `odd` — betting data ([dbml](db/dbml/odd.dbml))

```mermaid
erDiagram
    bettor ||--o{ syndicate : creates
    bettor ||--o{ runner : "is"
    syndicate ||--o{ runner : has
    bettor ||--o{ txn : places
    syndicate ||--o{ txn : in
    txn_type ||--o{ txn : types
    bet ||--o{ txn : "straight (bet_hash)"
    parlay ||--o{ txn : "parlay"
    parlay ||--|{ leg : has
    bet ||--o{ leg : "bet_hash"
    enhancement ||--o{ enhance_options : offered
    runner ||--o{ enhance_options : "options for"
    enhance_options ||--o{ enhanced : "picked as"
    enhancement ||--o{ enhanced : grants
```

| Table | What it is |
|---|---|
| `bettor` | A user account (Sign in with Apple `sub`), profile name, symbol and colour |
| `syndicate` | A league of friends; optional password, max runners, join code |
| `runner` | A bettor's seat in one syndicate, with its own unit balance |
| `round` | One row per Wed–Tue week per runner (H2H: per matchup), inserted when the syndicate starts |
| `bet` | Every price offered, one row per price change, keyed by `bet_hash` |
| `parlay` / `leg` | A parlay and its legs (each leg points at a `bet_hash`) |
| `txn_type` | `straight`, `parlay`, `unit` |
| `txn` | Every unit movement: straight bet, parlay or unit grant |
| `enhancement` | Catalogue of Juice: `clv`, `edge` or `team` types, with rarity (`Rook` / `Star` / `MVP` / `HOF`), cost and effect |
| `enhance_options` | dbt model: the Juice options currently offered to each runner (`juice` in the DBML) |
| `enhanced` | Enhancements a runner has picked and holds (`edge` in the DBML) |

How these play out in the game is in [`docs/GAME_RULES.md`](docs/GAME_RULES.md).

### `mart` — API read models

`mart_league`, `mart_team`, `mart_season`, `mart_week`, `mart_game`, `mart_sched`, `mart_game_oddbest`, `mart_game_oddall`, `mart_team_odds_recent`, `mart_team_season`, `mart_league_game_dates`, `mart_syndicate`, `mart_runner`, `mart_bettor`, `mart_bettor_league`, `mart_txn`, `mart_txn_enhanced`, `mart_v_txn_bets`. See [`dbt/models/mart/`](dbt/models/mart/).

---

## Getting started

```bash
# 1. Local Postgres + Kestra
docker compose -f docker/postgres-compose.yaml up -d
docker compose -f docker/kestra-compose.yaml up -d

# 2. Create schemas/tables and load seeds
#    needs .env.local (PGHOST, PGPORT, PGDATABASE, ...) in scripts/ or repo root
./scripts/apply_db.sh --env local
./scripts/load_seed.sh --env local

# 3. Build dbt models
cd dbt && dbt deps && dbt build

# 4. API (Neon) — needs fastapi/neon/.env, see its README
cd fastapi/neon && docker compose up --build
```

Then see [`dbt/README.md`](dbt/README.md) for models and how Kestra runs them, [`ios/README.md`](ios/README.md) for the app and [`web/README.md`](web/README.md) for the sites.

## Repo layout

```
db/        Postgres DDL, seeds, DBML diagrams
dbt/       dbt project (ball, odd, mart models; seeds; macros)
docker/    Local Postgres + Kestra compose files, secrets helper
fastapi/   API: neon/ (production) and local/ (local Postgres)
ios/       SwiftUI iOS app
kestra/    Kestra flow definitions
scripts/   DB apply/seed scripts and historical schedule seeders
web/       Next.js: main/ (unitleague.com) and admin/
docs/      Screenshots and other docs assets
```
