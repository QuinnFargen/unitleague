# UNIT League dbt

Turns the cleaned `src` tables (loaded by Kestra) plus the app's own `odd` writes into the `ball`, `odd` and `mart` tables the API reads.

```
src.*  ─┐                      ┌─> ball.*   (games, schedules, weeks)
        ├─> dbt models + seeds ┼─> odd.*    (bet price history, Juice options)
odd.*  ─┘   (bettor, txn, ...) └─> mart.*   (read models served by FastAPI)
```

## Layout

| Path | What's there |
|---|---|
| `models/sources/sources.yml` | Source declarations and tests for `src` (ESPN, The Odds API, Kalshi) and the app-written `odd` tables (syndicate, txn, runner, enhanced, ...) |
| `models/ball/` | Sports reference data built from ESPN |
| `models/odd/` | Bet price history and enhancement options |
| `models/mart/` | Denormalised read models for the API |
| `models/etl/` | Views Kestra queries to decide what to fetch next |
| `seeds/` | Static reference CSVs (leagues, teams, seasons, enhancements) |
| `macros/` | `grade_bet`, `generate_schema_name` |

## Naming

Model files are prefixed with their schema (`mart_game.sql`) and set `schema` + `alias` in their `config()`, so `mart_game` builds as **`mart.game`**. [`generate_schema_name`](macros/generate_schema_name.sql) uses the custom schema as-is (no `target_` prefix), so the tables land in the same schemas as the hand-written DDL in [`db/`](../db/).

## Models

### `ball`

| Model | Builds | Materialized | Notes |
|---|---|---|---|
| `ball_game` | `ball.game` | incremental (`league_id`, `game_id`) | One row per game with scores and period breakdowns |
| `ball_sched` | `ball.sched` | incremental, delete+insert | Two rows per game, one per team |
| `ball_week` | `ball.week` | table | Week boundaries per league/season |
| `ball_v_team` | `ball.v_team` | view | Teams with their ESPN id from `ball.meta` |

### `odd`

| Model | Builds | Materialized | Notes |
|---|---|---|---|
| `odd_bet` | `odd.bet` | incremental | Every price from The Odds API and Kalshi as SCD2 history. `bet_hash` = `md5(bookmaker ‖ game_id ‖ team_id ‖ bet_type)`; `end_ts` set with `LEAD()` when the next pull supersedes it; `active` = current price |
| `odd_enhance_options` | `odd.enhance_options` | table | The Juice options currently offered to each runner: all CLV cards, up to 3 random Edges, one random attribute per Team card. Shown as `juice` in the [DBML](../db/dbml/odd.dbml) |
| `odd_v_enhance_options` | `odd.v_enhance_options` | view | Options joined to enhancement details, for the API |
| `odd_v_enhanced` | `odd.v_enhanced` | view | Enhancements a runner owns |
| `odd_v_parlay` | `odd.v_parlay` | view | Parlays flattened to one row per leg |
| `odd_v_txn` | `odd.v_txn` | view | Transactions with bet and game details |

### `mart`

| Model | Materialized | Serves |
|---|---|---|
| `mart_league`, `mart_season`, `mart_week`, `mart_league_game_dates` | table | League/season status, week lists, dates with games |
| `mart_team`, `mart_team_season`, `mart_team_odds_recent` | table | Team pages, season records, recent results against the line |
| `mart_game`, `mart_sched` | table | Games and per-team schedules with margin and total |
| `mart_game_oddbest` | incremental (`game_id`) | Best active price per game for ML / SPR / O/U |
| `mart_game_oddall` | view | Every bookmaker's price for one game |
| `mart_txn` | table | Every transaction, graded (`won`) |
| `mart_txn_enhanced` | table | Which owned enhancements apply to each straight bet |
| `mart_v_txn_bets` | view | Bet history for the app |
| `mart_runner` | view | Runner balances (`balance` and `balance_enhanced`) |
| `mart_syndicate`, `mart_bettor`, `mart_bettor_league` | table / view | Syndicate and bettor summaries |

### `etl`

`etl_v_fetch_espn_sched_future` and `etl_v_fetch_game_latlon` are views Kestra reads to build its fetch lists (upcoming games; game locations for weather).

## Macros

**[`grade_bet(bet_type, points, team_id, game_alias)`](macros/grade_bet.sql)** returns `true` / `false`, or `null` while the game has no result:

| `bet_type` | Wins when |
|---|---|
| `ML` | `team_id = won_team_id` |
| `SPR` | team's score + `points` > opponent's score |
| `OVER` | home + away > `points` |
| `UNDER` | home + away < `points` |

An exact push on a spread or total grades as `false` (a loss). See [enhancement.md](seeds/odd/enhancement.md) for why some Edges need a three-state result.

## Seeds

| Seed | Schema | Contents |
|---|---|---|
| `ball/league.csv` | `ball` | The six leagues (1 NBA, 2 NFL, 3 NHL, 4 MLB, 5 CFB, 6 CBB) |
| `ball/team.csv` | `ball` | Teams, conferences, divisions, location, colour, mascot |
| `ball/season.csv` | `ball` | Season date boundaries per league-year |
| `ball/meta.csv` | `ball` | Source id mappings (e.g. ESPN team ids) |
| `odd/txn_type.csv` | `odd` | `1 straight`, `2 parlay`, `3 unit` |
| `odd/enhancement.csv` | `odd` | The live Juice catalogue (CLV, Team and Edge cards) |
| `odd/idea_enhancement.csv` | — | Edge ideas parked until their tracking exists; disabled in `seeds.yml` |

Column types are pinned in [`dbt_project.yml`](dbt_project.yml) so seeds match the DDL. [`seeds/odd/enhancement.md`](seeds/odd/enhancement.md) explains how each Edge is measured and what it would take to build the rest.

## Running

Needs dbt with the Postgres adapter and a `unitleague` profile in `~/.dbt/profiles.yml`:

```yaml
unitleague:
  target: local
  outputs:
    local:
      type: postgres
      host: localhost
      port: 5432
      dbname: SPORT
      user: postgres
      password: postgres
      schema: public
      threads: 4
```

```bash
cd dbt
dbt deps            # installs dbt_utils
dbt seed            # load reference CSVs
dbt build           # run models + tests
dbt build -s mart_runner+    # one model and everything downstream
```

### In production

There is no single `dbt build`. Each Kestra flow clones `main`, passes the Neon profile inline from Kestra secrets, and runs `dbt run --select` on the models its new data feeds (`+` = and everything downstream):

| Flow | Selects |
|---|---|
| `all_odds_api_daily`, `kalshi_markets` | `odd_bet+` |
| `base_espn_sched_backfill` | `ball_game+` |
| `basket_` / `foot_` / `puck_espn_sched_backfill`, `espn_sched_future` | `ball_game ball_sched` |
| `foot_espn_weeks` | `ball_week` |
| `all_dbt_daily` (12:00) | `mart_game+ mart_league+ mart_sched+ mart_season+ mart_syndicate+ mart_team+ mart_team_season+ mart_txn+ mart_txn_enhanced+ mart_game_oddbest+ odd_enhance_options+` |

Seeds and tests are not run by Kestra; run `dbt seed` / `dbt test` by hand after changing a CSV.
