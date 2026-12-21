# How UNIT League works

UNIT League is a fantasy league where the roster is your betting record. Everyone plays with **units (Ⓝ)**, a play-money currency that can't be bought or cashed out. Whoever has the most units at the end of the season wins.

This page describes the rules as the code implements them today. Where the code and the intended design differ, there's a note.

---

## Glossary

| Term | Meaning |
|---|---|
| **Unit (Ⓝ)** | The play-money currency. |
| **Bettor** | A user account (Sign in with Apple). |
| **Syndicate** | A league of friends, tied to one sport (NFL, NBA, NHL, MLB, CFB or CBB) and season. |
| **Open** | A free syndicate anyone can join, one per league and season ("NFL Open"). No admin. |
| **Runner** | A bettor's seat in one syndicate, with its own balance. The same bettor can run in several syndicates. |
| **Pick** | One bet: a straight bet or a parlay. |
| **Price** | Decimal odds. A 2 Ⓝ pick at 2.46 returns 4.92 Ⓝ. |
| **Implied** | The probability the price implies: `1 / price` (2.46 → 41%). |
| **Juice** | Enhancements that improve a runner's prices, stakes or payouts. |

## 1. Getting units

- Joining an **Open** gives the runner **100 Ⓝ** in it (its `start_units`, or 100 if unset). Other syndicates grant their start units when they start.
- Units always belong to a syndicate. Older bettors may have picks from before Opens, stored as `syndicate_id = 0` ("Solo Loser"); new picks there are refused.
- Every unit movement is a row in `odd.txn`. Grants and syndicate start units are `unit` transactions (type 3).

## 2. Syndicates

1. **Create.** Any bettor can create a syndicate. They become its admin. Settings: name, sport, **type** (H2H, Unit or Survivor, see [Game modes](#6-game-modes)), symbol and colour, public or private (public syndicates can be found and joined by anyone; private ones only with the code), optional password, optional max runners, **start units** (what each runner begins with) and a `config` (e.g. `max_active_edges`).
2. **Join.** Others join with the syndicate's join code (and password, if set). Joining fails if the syndicate is full.
3. **Start.** The admin starts the syndicate. Each active runner is given the start units in the syndicate. Each runner also needs a paid-for spot: **pro** members are always covered, **free** members spend one of their `prepaid_syndicates` (everyone begins with 1, their free syndicate), and the admin pays $1 for each runner with none left (a placeholder paywall, nothing is charged). Joining costs nothing. Before the start, a runner's balance is 0. Starting also writes the syndicate's **rounds** to `odd.round` (see below).
4. **Play.** Runners place picks on games in the syndicate's sport. Balances are ranked in the syndicate standings. Only the syndicate's own runners can bet in it.

### Opens

An Open is a syndicate with `is_open = true`. There is at most one per league and season, it has no admin and never needs starting, and anyone can look inside without joining.

- **Joining** is free for now, at any point until the Open is marked `is_completed`. Each bettor can join each Open once; `odd.bettor.open_season_ids` logs the seasons (202026 = NFL 2026).
- **Green or red** on the Syndicate tab comes from `mart.league.is_open`: green while the league's newest Open is running, red when it is completed or there isn't one. A completed Open can still be viewed until the next season's exists.
- Opens don't write rounds to `odd.round`.

## 3. Picks

### Bet types

| Type | Wins when |
|---|---|
| **ML** (moneyline) | Your team wins. |
| **SPR** (spread) | Your team's score + the spread beats the opponent's score. |
| **OVER** | Combined score is above the total. |
| **UNDER** | Combined score is below the total. |

Prices come from The Odds API and Kalshi. The Picks screen shows the best current price per market across bookmakers.

### Straight bets

Pick a market, choose the units to risk, and submit. The confirm sheet shows units risked, price, return (`units × price`) and implied probability.

### Parlays

Combine legs into one pick. The parlay price is the **product of the leg prices**.

- Any leg loses → the parlay loses.
- Any leg still ungraded → the parlay is pending.
- All legs win → the parlay wins.

### Grading

Picks are graded after the game's final score lands (the daily ESPN backfills, then dbt).

> **Pushes count as losses.** If the score lands exactly on the spread or total, the pick is graded as a loss. A refund-on-push rule isn't built yet.

### Canceling

A runner can cancel their own pick. Canceled picks don't count toward the balance.

## 4. Balance

A runner's balance is the sum of their transactions in the syndicate:

| Transaction | Effect on balance |
|---|---|
| Unit grant / start units | `+ units` |
| Pick, pending or lost | `− units` |
| Pick, won | `+ units × price` |

Two balances are tracked: **balance** (raw prices and stakes) and **balance_enhanced** (with Juice applied, using `price_enhanced` and `unit_enhanced`).

> **Check this:** as written, a winning pick adds `units × price` without also taking off the stake, so the net gain on a win is the full return rather than `units × (price − 1)`. See [`mart_runner.sql`](../dbt/models/mart/mart_runner.sql).

## 5. Juice (enhancements)

Each day dbt deals every active runner a set of Juice **options**. A runner picks from their options to own an enhancement in that syndicate. Owned enhancements apply to future picks.

There are three kinds of Juice:

### CLV cards

Closing Line Value cards, one per bet type: **ML**, **SPR** and **O/U**. A CLV card applies to straight bets of its bet type. All three are offered every day. Cards can stack in levels; the multiplier scales with the level.

### Team cards

Each Team card is dealt with one random attribute value, and applies to picks on teams that match it:

| Card | Matches teams by |
|---|---|
| Color | Primary colour |
| Region | Geographic region |
| Mascot | Mascot animal or nickname |
| Conference | Conference |

### Edges

Edges are rule-based perks with a rarity. Up to **3 random Edges** are offered each day. If the syndicate sets `max_active_edges`, a runner at the limit must sell an Edge to take a new one.

| Rarity | Cost |
|---|---|
| Rook | 1 |
| Star | 2 |
| MVP | 3 |
| HOF | 5 |

Edges live today:

| Edge | Rarity | Effect |
|---|---|---|
| Large Stake | Rook | +1 unit on a pick of 3+ units |
| Whale | Rook | ×1.5 payout on any single pick staking 50+ units |
| Parlay Prophet | Rook | +0.20 to the combined parlay odds per leg |
| Line Shopper | Star | +0.10 odds on every pick |
| Off the Board | Star | +0.15 odds on your first pick each round |
| The Grinder | Star | +2 units on each winning pick |
| Hometown Hero | Star | Pin a team; its picks get +0.20 odds |
| Steam Chaser | MVP | Favourites (odds under 2.00) get +0.30 odds |
| Longshot Larry | MVP | Underdogs (odds 2.00+) get +0.75 odds |
| Sharp Money | MVP | Each winning underdog grants a CLV card |
| Rake Back | MVP | +2 units each time you place a pick |
| Vig Cutter | HOF | Losing picks refund 20% of the stake |

The full catalogue is in [`enhancement.csv`](../dbt/seeds/odd/enhancement.csv). Edge ideas not yet built, and what each needs, are in [`enhancement.md`](../dbt/seeds/odd/enhancement.md).

> **How Juice is applied today:** the app computes `price_enhanced` / `unit_enhanced` when the pick is placed and sends them with it. Edges that depend on a result or on the round ending need server-side settlement, which isn't built yet (see `enhancement.md`). How an Edge's cost is paid is not enforced by the API yet.

## 6. Game modes

### Rounds

A syndicate's season is split into **rounds** of one week each, **Wednesday to Tuesday**, so every NFL week (Thursday to Monday) sits inside a single round. When the syndicate starts, every round is written to `odd.round`:

- Round 1 starts on the next Wednesday on or after the start date (that same day if it's a Wednesday).
- Rounds keep going while their start date is on or before the regular-season end (`ball.season.reg_end_dt`) of the league's current season. A syndicate started after that gets no rounds.
- Each row carries the syndicate, its type, the league, the round number and dates, and the runner (and their bettor).

### H2H (head-to-head)

Like fantasy football. The whole schedule is set when the syndicate starts: each round, every runner is paired with one opponent (a round robin, repeated once everyone has played everyone). The runner who gains more units in the round wins the matchup. Standings are a win/loss record.

- One `odd.round` row per matchup: `runner_id` is the home runner, `opp_runner_id` the away runner.
- With an odd number of runners, one runner sits out each round: their row has `is_bye_round = true` and no opponent. The bye rotates so everyone sits once per cycle.

### Unit

Classic bankroll race: the runner with the most units at the end of the season wins.

- One `odd.round` row per runner per round, with no opponent.
- **Weekly wins:** the runner who gains the most units in a round takes that round, so a weekly-wins record sits beside the balance.
- *Idea, not built:* if a few runners win most weeks, split the syndicate into divisions, each with its own record.

### Survivor

Each round, the survivor who gains the fewest units is **eliminated**. The last survivor wins.

- One `odd.round` row per runner per round, with no opponent. Eliminated runners keep their rows and keep playing.
- **Comeback:** if the top eliminated runner in a round gains more than the top survivor, they come back in, and the two lowest survivors drop out that round instead of one.

> **Not built yet:** round results (H2H wins and losses, Unit weekly wins, Survivor eliminations and comebacks) are meant to come from a `mart.round` dbt model. Until it exists, the standings show balance only.

## 7. Winning

| Mode | Winner |
|---|---|
| H2H | Best win/loss record at the end of the season |
| Unit | Highest balance at the end of the season |
| Survivor | Last runner not eliminated |

---

Play money only. No deposits, no withdrawals, no prizes. See [Responsible play](https://unitleague.com/responsible-play).
