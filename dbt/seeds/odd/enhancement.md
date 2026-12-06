# Edge enhancements: measurement & tracking

This covers the Edge rows (ids 8–43). Only the **Easy** ones are live in
[enhancement.csv](enhancement.csv) (8, 10, 11, 12, 13, 17, 20, 22, 25, 30, 31, 36). The rest are
parked in [idea_enhancement.csv](idea_enhancement.csv), which is disabled in `seeds.yml`; move a
row back once its tracking exists. Rarity tiers are Rook (cost 1), Star (2), MVP (3), HOF (5).
For each Edge it says **when** it is evaluated, **how** to tell whether its condition was met
against a runner's picks, **what has to be tracked** (on the bettor/runner, the syndicate (league),
the team, and the pick/txn), and **how feasible** it is with today's schema.

CLV (ids 1–3) and Team-attribute (ids 4–7) enhancements already work through
`mart_txn_enhanced` and are out of scope here.

---

## 1. Shared concepts the Edges depend on

### What exists today

| Entity | Table | Useful columns for Edges |
|---|---|---|
| Bettor | `odd.bettor` | `favorite_team_id` |
| Runner (bettor in a syndicate) | `odd.runner` | `runner_id`, `bettor_id`, `syndicate_id`; balance is derived in `mart_runner` |
| Syndicate ("league") | `odd.syndicate` | `league_id`, `start_units`, `config` (json), `is_started` |
| Owned enhancement | `odd.enhanced` | `enhancement_id`, `team_id` (0 = none), `level`, `start_dt`, `active` |
| Pick | `odd.txn` | `unit`, `price`, `unit_enhanced`, `price_enhanced`, `insert_dt`, `game_dt`, `parlay_id`, `txn_type_id` (3 = unit adjustment) |
| Parlay legs | `odd.parlay`, `odd.leg` | `leg.price`, `leg.price_enhanced` |
| Line history | `odd_bet` (SCD2) | `price`, `points`, `start_ts`, `end_ts` per `bet_hash` |
| Game | `ball.game` / `mart_game` | `h`, `a`, `won_team_id`, period scores `h1..h10` / `a1..a10`, `game_ts` |
| Team | `ball.team` / `mart_team` | `color`, `conf`, `div`, `region`, `mascot`, `category` |
| Week | `ball_week` | `week_id`, `week_start_dt`, `week_end_dt` (already joined in `mart_txn`) |

### Gaps that affect many Edges

1. **"Round" is not defined.** Most Edges say "each round" or "end of round". The natural fit is
   the league week (`ball_week.week_id`, already on `mart_txn`). Whatever the choice, it should be
   one definition that every Edge uses, plus a way to know a round is *closed* (all of its games
   final) so round-end Edges can be settled once.
2. **Edges are only applied at placement.** The client computes `price_enhanced` / `unit_enhanced`
   and posts them on `odd.txn`. That works for Edges that are known when the bet is placed. It does
   not work for Edges that depend on the result (`on_win`, `on_loss`, `push`), on later bets
   (`last_bet`, `both_sides`, `largest_bet`), or on the round closing (`round_end`).
   **Recommendation:** add an effect ledger, e.g. `odd.txn_effect (txn_id, enhanced_id, effect,
   delta, phase, applied_ts)`, written server-side, so each Edge's contribution to a pick is
   recorded and auditable. Flat unit grants (Rake Back, Bankroll Baron, Compounder…) can be
   `odd.txn` rows with `txn_type_id = 3` and a `description` naming the Edge.
3. **No balance snapshot on a pick.** Balance is derived in `mart_runner`. Edges that check balance
   at placement (House Money, Degenerate) need `balance_at_place` stored on `odd.txn`; it can't be
   rebuilt reliably afterwards because bets settle out of order.
4. **No Edge order on the runner.** `odd.enhanced` has no slot/position, so "the Edge to its left"
   (Wiseguy) and effect stacking order are undefined. Add `odd.enhanced.slot smallint`.
5. **Grading is two-state.** `grade_bet` returns `false` for an exact spread or total push
   (`h + points = a`), so pushes count as losses. Push Protection, Vig Cutter, Hot Hand and Tilt
   all need a three-state result (`win | loss | push`, plus `void` for canceled or postponed games).
6. **Free stake isn't modeled.** `mart_runner.balance_enhanced` subtracts `unit_enhanced` on a
   loss, so any "free" stake (Ticket Stub, Overweight, House Money) would be charged to the
   balance. The stake the bettor paid (`unit`) and the stake used for payout (`unit_enhanced`) need
   to be settled separately.

### Evaluation phases used below

- **Place**: decidable when the pick is submitted (odds, stake, team, balance at that moment).
- **Settle**: decidable when that pick's game is final (win / loss / push).
- **Round end**: decidable only when every pick in the round has settled.
- **Ongoing**: state carries across rounds (permanent scaling, streaks).

### Feasibility scale

- **Easy**: data exists today; it's a SQL/API rule.
- **Medium**: needs one or two new columns or the effect ledger, but the logic is simple.
- **Hard**: needs new reference data, round-close orchestration, or engine-level changes.

---

## 2. Summary

| id | Edge | edge_type | Phase | Main new tracking | Feasibility |
|---|---|---|---|---|---|
| 8 | Large Stake | risk | Place | none (no payoff defined) | Easy |
| 9 | Consensus Color | trigger | Round end | round definition (no payoff defined) | Medium |
| 10 | Line Shopper | price | Place | none | Easy |
| 11 | Off the Board | price | Place | round definition | Easy |
| 12 | Steam Chaser | price | Place | none | Easy |
| 13 | Longshot Larry | price | Place | none | Easy |
| 14 | Ladder | price | Place | settled wins this round at placement time | Medium |
| 15 | The Buyback | price | Settle | settle-time odds, effect ledger | Medium |
| 16 | Ticket Stub | unit | Place | paid vs free stake | Medium |
| 17 | The Grinder | balance | Settle | effect ledger / unit txn | Easy |
| 18 | Overweight | unit | Round end | largest bet in round, free stake | Medium |
| 19 | House Money | unit | Place | `balance_at_place`, free stake | Medium |
| 20 | Whale | risk | Place | none | Easy |
| 21 | The Closer | clv | Settle | closing line per pick | Medium |
| 22 | Sharp Money | clv | Settle | CLV card grant | Easy |
| 23 | Tout | clv | Ongoing | CLV grant events per round | Medium |
| 24 | Market Maker | clv | Round end | round close job | Medium |
| 25 | Hometown Hero | team | Place | pinned team (`enhanced.team_id`) | Easy |
| 26 | Bandwagon | team | Place | distinct winning teams this round | Medium |
| 27 | Rivalry Week | trigger | Place | rivalry reference data | Medium (division) / Hard (rivalry) |
| 28 | Franchise Player | team | Ongoing | pinned team + permanent win count | Medium |
| 29 | Push Protection | balance | Settle | three-state grading | Medium |
| 30 | Rake Back | balance | Place | unit txn per bet | Easy |
| 31 | Vig Cutter | balance | Settle | refund ledger | Easy |
| 32 | Bankroll Baron | balance | Round end | round close job | Medium |
| 33 | Compounder | balance | Round end | balance at round close | Medium |
| 34 | Hot Hand | trigger | Place | settled streak at placement time | Medium |
| 35 | Buzzer Beater | trigger | Round end | "last bet" rule, settle-time odds | Hard |
| 36 | Parlay Prophet | price | Place | none | Easy |
| 37 | Hedge Lord | risk | Settle | opposite-side detection, retroactive odds | Medium |
| 38 | Lock of the Day | risk | Place + Settle | designated pick flag | Medium |
| 39 | Tilt | risk | Ongoing | permanent loss count | Medium |
| 40 | Bad Beat Kid | risk | Settle | in-game state (period scores) | Hard |
| 41 | Wiseguy | trigger | Any | Edge slot order, engine | Hard |
| 42 | The Regular | trigger | Any | engine-level double application | Hard |
| 43 | Degenerate | risk | Place + Round end | `balance_at_place`, round stake totals, enforcement | Hard |

---

## 3. Edge details

Notation: `pick` = one `odd.txn` row (straight) or parlay txn; `round(pick)` = the week the pick's
game falls in; `R` = the runner (`bettor_id` + `syndicate_id`); `E` = the runner's active
`odd.enhanced` row for that Edge.

### Triggers with no payoff yet

**8 · Large Stake** (`min_units: 3`)
- Measure: `pick.unit >= 3`.
- Tracking: nothing new.
- Feasibility: **Easy** to detect. It has no `effect`/`value`/`cost`, so it's a condition with
  no reward. Decide whether it gates another Edge or needs its own payoff.

**9 · Consensus Color** (`require_same_color: true`)
- Measure: every pick R made in a round is on a team with the same `team.color`. Totals (no
  `team_id`) and parlays need a rule: excluded, or they break consensus.
- Tracking: round definition. Optionally store `team_color` on the pick so later team-data edits
  don't change the result.
- Feasibility: **Medium**. Detection is a `count(distinct color) = 1` per round. Like Large Stake
  it has no payoff defined.

### Price (odds) Edges

**10 · Line Shopper** (+0.10 odds per bet)
- Measure: always met. `price_enhanced = price + 0.10 × level`.
- Tracking: none beyond what `odd.txn` has.
- Feasibility: **Easy**.

**11 · Off the Board** (+0.15 odds, first bet each round)
- Measure: pick is R's earliest non-canceled `insert_dt` in `round(pick)`.
- Tracking: round definition. If the first bet is canceled, decide whether the next one inherits.
- Feasibility: **Easy**.

**12 · Steam Chaser** (favorites < 2.00 get +0.30)
- Measure: `pick.price < 2.00` at placement.
- Tracking: none. Parlays: apply per leg (`leg.price`) or skip.
- Feasibility: **Easy**.

**13 · Longshot Larry** (underdogs ≥ 2.00 get +0.75)
- Measure: `pick.price >= 2.00` at placement.
- Tracking: none.
- Feasibility: **Easy**.

**14 · Ladder** (+0.05 per win this round, resets each round)
- Measure: at placement, `n = count(R's picks in round(pick) already graded won)`;
  bonus `= 0.05 × n`.
- Tracking: graded results available at placement time (`mart_txn.won` refreshes on dbt runs, so
  "already won" depends on refresh cadence). Store `n` on the pick or in the ledger so it doesn't
  change later.
- Feasibility: **Medium**.

**15 · The Buyback** (winning bets settle at ×1.25 odds)
- Measure: at settle, `won = true` → payout uses `price × 1.25`.
- Tracking: settle-time odds. Can't be baked into `price_enhanced` at placement without being
  applied to losers too (harmless for a loss, but it misreports the pick's odds). Use the effect
  ledger, or compute it in `mart_runner` from `E` + `won`.
- Feasibility: **Medium**.

**36 · Parlay Prophet** (+0.20 per leg to combined odds)
- Measure: `pick.parlay_id is not null`; bonus `= 0.20 × leg_count`.
- Tracking: none; legs are in `odd.leg`.
- Feasibility: **Easy**. Note that `odd.txn.price_enhanced` isn't written for parlays today
  (only `parlay.price_mult` and leg-level `price_enhanced`), so decide where the combined
  enhanced odds live.

### Unit (stake) Edges

**16 · Ticket Stub** (+3 free stake per bet)
- Measure: always met. `unit_enhanced = unit + 3`, but only `unit` comes out of the balance.
- Tracking: settle the paid stake and the payout stake separately (gap 6).
- Feasibility: **Medium**.

**18 · Overweight** (largest bet each round gets +10 stake)
- Measure: pick with max `unit` among R's picks in the round. Unknowable until the round's betting
  closes, so it's a **round-end** adjustment, not placement. Ties need a rule (earliest wins).
- Tracking: round close job; free-stake settlement; effect ledger.
- Feasibility: **Medium**.

**19 · House Money** (+8 stake while balance ≥ 100)
- Measure: `balance_at_place >= 100`.
- Tracking: `odd.txn.balance_at_place` (gap 3). The threshold of 100 assumes a fixed
  `syndicate.start_units`; consider scaling it as a percentage of start units.
- Feasibility: **Medium**.

### Balance (flat units) Edges

**17 · The Grinder** (+2 units per winning bet)
- Measure: settle, `won = true`.
- Tracking: a unit txn (`txn_type_id = 3`) or ledger row per win, idempotent per pick.
- Feasibility: **Easy**.

**29 · Push Protection** (+5 units on push/void instead of refund)
- Measure: settle, result is `push` or `void`.
- Tracking: three-state grading (gap 5). Void = canceled/postponed game, not a bettor
  cancellation (`txn.canceled`), or people would cancel bets to farm it.
- Feasibility: **Medium** (grading change is the blocker).

**30 · Rake Back** (+2 units per bet placed)
- Measure: on placement. Reverse it if the pick is canceled.
- Tracking: unit txn linked to the pick (so a cancel can undo it).
- Feasibility: **Easy**.

**31 · Vig Cutter** (losing bets refund 20% of stake)
- Measure: settle, `won = false` (excluding pushes once grading is three-state).
  Refund `0.20 × unit` (paid stake, not free stake).
- Tracking: ledger/unit txn per losing pick.
- Feasibility: **Easy**.

**32 · Bankroll Baron** (+15 units at end of round)
- Measure: once per round R owns `E`. Decide whether R must have placed a bet that round.
- Tracking: round close job that writes one unit txn per runner per round (idempotent on
  `runner_id + week_id + enhanced_id`).
- Feasibility: **Medium** (the round-close job is shared infrastructure for 24, 32, 33, 43).

**33 · Compounder** (+1 unit per 10 balance at round end, cap 25)
- Measure: `min(floor(balance / 10), 25)` at round close.
- Tracking: balance at round close (after all round picks settle, before other round-end grants;
  the order matters).
- Feasibility: **Medium**.

### CLV Edges

**21 · The Closer** (beat the closing line → 1 CLV card)
- Measure: closing price = the `odd_bet` row for the pick's `bet_hash` that was live at
  `game_ts` (`start_ts <= game_ts < coalesce(end_ts, ∞)`). Met when `pick.price > closing_price`
  (decimal odds). For spreads/totals, a points-based rule is better (`pick.points` vs closing
  `points`).
- Tracking: store `closing_price` / `closing_points` on the pick at settle, so later line pulls
  don't change it. Parlays: per leg or skip.
- Feasibility: **Medium**. The data exists (SCD2 history). Line pulls stop near kickoff, so
  "closing" is really "last pull before start."

**22 · Sharp Money** (winning underdog ≥ 2.00 → CLV card)
- Measure: settle, `won = true and price >= 2.00`.
- Tracking: granting a card = inserting/levelling an `odd.enhanced` CLV row. Decide which CLV card
  (matching the pick's bet type is the obvious choice).
- Feasibility: **Easy**.

**23 · Tout** (first CLV card each round is duplicated)
- Measure: the first CLV grant event for R in a round → grant one extra.
- Tracking: CLV grants need to be events with a timestamp and round (today `odd.enhanced` rows
  only have `start_dt`, and option picks and Edge grants look the same). Add a `source` column on
  `odd.enhanced` (`option | edge_grant`) plus `granted_by_enhanced_id`.
- Feasibility: **Medium**.

**24 · Market Maker** (1 CLV card per 3 bets at round end)
- Measure: `floor(count(R's non-canceled picks in round) / 3)`.
- Tracking: round close job; CLV grant event.
- Feasibility: **Medium**.

### Team Edges

**25 · Hometown Hero** (pinned team gets +0.20 odds)
- Measure: `pick.team_id = E.team_id`.
- Tracking: the pin can live on `odd.enhanced.team_id` (already exists). The UI needs a "pick a
  team" step when the Edge is bought. Default could be `bettor.favorite_team_id`. Decide if the pin
  can change.
- Feasibility: **Easy**.

**26 · Bandwagon** (+0.10 per distinct team won with this round)
- Measure: at placement, `n = count(distinct team_id)` among R's won picks this round.
- Tracking: same as Ladder (graded results at placement; freeze `n`).
- Feasibility: **Medium**.

**28 · Franchise Player** (each pinned-team win permanently adds +0.05)
- Measure: bonus `= 0.05 × count(R's won picks on E.team_id since E.start_dt)`; applied to picks
  on the pinned team.
- Tracking: pin on `E.team_id`. Count can be derived from `mart_txn` or kept as a counter on `E`
  (e.g. reuse `level`, though `level` means stacked copies elsewhere, so a separate `stacks`
  column is clearer).
- Feasibility: **Medium**.

**27 · Rivalry Week** (division/rivalry games pay ×1.3)
- Measure: division game = `home.div = away.div` (and same `conf`). Rivalry = membership in a
  rivalry list.
- Tracking: `team.div` exists. True rivalries need a new seed, e.g. `ball.rivalry (team_id_a,
  team_id_b)`.
- Feasibility: **Easy** for division-only, **Hard** for curated rivalries (needs maintained
  reference data per league).

### Trigger Edges

**34 · Hot Hand** (+0.10 per consecutive win; resets on a loss)
- Measure: at placement, the streak = R's consecutive wins counting back from the most recently
  *settled* pick, ordered by settle time (`game_ts`), not insert time. Pushes neither extend nor
  break it (rule to decide).
- Tracking: three-state grading; freeze the streak value on the pick.
- Feasibility: **Medium**.

**35 · Buzzer Beater** (last bet each round settles at ×2 odds)
- Measure: R's latest `insert_dt` in the round. Only known once betting for the round closes. A
  bet placed Thursday is "last" until another is placed Sunday.
- Tracking: round close job; settle-time odds (ledger). Needs a rule for when a round's betting
  closes (last game start of the week).
- Feasibility: **Hard**. Easy to compute, but you can't show the bettor the enhanced odds at
  placement, and the bonus can move between picks. Consider "last game of the round" (latest
  `game_ts`) instead: it's known at placement.

**41 · Wiseguy** (copies the Edge to its left)
- Measure: none on its own. It mirrors the Edge in `slot - 1`.
- Tracking: `odd.enhanced.slot` (gap 4); rules for copying another Wiseguy, an empty slot, or
  Edges with state (Franchise Player's pin, Lock of the Day's designation).
- Feasibility: **Hard**. It needs the Edge evaluation to be a generic engine (each Edge a
  function of `(effect, value, config)`) rather than per-Edge SQL.

**42 · The Regular** (retriggers every bet once; all effects apply twice)
- Measure: always met. Every other Edge's effect is applied twice.
- Tracking: engine-level. Define stacking: `odds_add` twice = +2×value; `odds_mult` twice =
  value²; grants twice = 2 cards. Penalties (Lock, Tilt) presumably also double.
- Feasibility: **Hard**. Same engine requirement as Wiseguy, and it changes the balance of every
  other Edge.

### Risk Edges

**20 · Whale** (×1.5 payout on a single bet staking 50+)
- Measure: `pick.unit >= 50` (paid stake; decide if free stake counts). "Single bet" = straight
  only, not parlays.
- Tracking: none.
- Feasibility: **Easy**. 50 units is large compared with typical `start_units`; consider a % of
  balance.

**37 · Hedge Lord** (bet both sides of a game → both sides +0.40)
- Measure: R has non-canceled picks on the same `game_id` with opposite sides: different
  `team_id` for ML/SPR, or OVER + UNDER. Decide if ML on one side and SPR on the other counts.
- Tracking: the first pick's odds were fixed before the second existed, so the bonus has to be
  applied retroactively at settle (ledger). Canceling one side must remove the bonus from both.
- Feasibility: **Medium**.

**38 · Lock of the Day** (designated bet: ×2 odds, −15 units if it loses)
- Measure: the pick R designated; settle → win pays ×2 odds, loss also writes a −15 unit txn.
- Tracking: `odd.txn.lock_enhanced_id` (or a flag) plus an API rule allowing one Lock per day
  (or round; the name says day, the scope says designated bet).
- Feasibility: **Medium**.

**39 · Tilt** (+0.15 permanent odds per loss, −5 units per loss)
- Measure: `n = count(R's lost picks since E.start_dt)`; odds bonus `= 0.15 × n` on every new
  pick; each loss also writes −5 units.
- Tracking: permanent loss counter (derived or stored on `E`); penalty unit txns.
- Feasibility: **Medium**. Uncapped growth: after 10 losses every bet is +1.50, so consider a cap.

**40 · Bad Beat Kid** (winning bet flips to a loss → +50 units)
- Measure: the pick was winning at some checkpoint and lost at the final. With `ball.game`
  period scores (`h1..h10`, `a1..a10`), "winning at the end of any period" can be computed for
  ML and SPR (and for totals once cumulative points pass the line… but an Over can't flip back,
  so totals only apply to Unders).
- Tracking: period scores are already stored; nothing new per pick. A true "blown lead" (live
  in-game lead) isn't possible without play-by-play.
- Feasibility: **Hard**. Period-end checkpoints are doable but coarse, and whether period
  columns are filled consistently varies by league and ESPN source.

**43 · Degenerate** (×3 odds; can't skip a round; must stake ≥ 50% of balance each round)
- Measure: odds part is placement (×3). Constraint part at round close:
  `sum(unit in round) >= 0.5 × balance_at_round_start`, and `count(picks in round) >= 1`.
- Tracking: balance at round start; round stake totals; a rule for what happens on violation
  (forfeit the Edge? penalty units? block other actions?). The API could also enforce it up front
  by not letting the round close below the threshold, but rounds close when games start, not when
  the bettor acts.
- Feasibility: **Hard**. Detection is easy once rounds exist; enforcement and the violation
  consequence are product decisions.

---

## 4. Suggested build order

1. **Placement-only Edges** with today's schema: 10, 11, 12, 13, 20, 25, 30, 36, and 27 as
   division-only. Server-side calculation of `price_enhanced` instead of trusting the client.
2. **Effect ledger + settle hook**: 15, 17, 22, 31, 37, 38; then three-state grading for 29
   and 34.
3. **Round definition + round-close job**: 9, 18, 24, 32, 33, then 14, 26, 34, 35, 43.
4. **Free-stake settlement and `balance_at_place`**: 16, 18, 19, 43.
5. **Ongoing/permanent state**: 21 (closing line snapshot), 23, 28, 39.
6. **Engine work**: 41, 42, and 40.
