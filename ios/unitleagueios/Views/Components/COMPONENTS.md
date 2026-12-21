# Components

Reusable views used across the app's tab structure. Each file ends with a `#Preview` block using mock data from `PreviewMocks.swift`.

---

## ViewTeamBanner

**Purpose:** Reusable team header card — gradient background, sport icon, team name, conference/division/mascot metadata.

**Models:** `Team`, `League`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `ViewTeamList` (team list row, `showChevron: true`)
- `ViewSched` (schedule header)
- `ViewGameDetail` (away and home team links)

**Sub-components:** `TeamMetaRow` (private)

**Environment:** `AppTheme`

---

## ViewSched

**Purpose:** Full-screen team schedule — year/recent mode filter, game-by-game results, highlights the last completed game.

**Models:** `Team`, `League`, `Sched`

**Data source:** `SchedService.fetchSchedule(teamId:yr:)` on `.task`.

**Used in:**
- `ViewTeamList` (NavigationLink destination)
- `ViewGameDetail` (away and home team links)

**Sub-components:** `ViewTeamBanner`, `FilterChip`, `SchedCard` (private)

**Environment:** `AppTheme`

---

## ViewTeamList

**Purpose:** Browseable list of all teams in a league with conference/division filter chips. Also supports a picker mode: optional `presetConf`/`presetColor`/`presetRegion`/`presetCategory` pre-filter the server-side fetch, `pickerTitle` overrides the nav title, and `onSelect` (if set) replaces the `ViewSched` `NavigationLink` with a tap callback for the selected `Team`.

**Models:** `Team`, `League`

**Data source:** `TeamService.fetchTeams(leagueId:conf:color:region:category:)` on `.task`.

**Used in:**
- `TabResearchView` (one instance per selected league, browse mode)
- `SheetAddJuice` (team-enhancement picker, preset-filtered by the enhancement's attribute + `onSelect`)

**Sub-components:** `ViewTeamBanner`, `FilterChip`, `ViewSched` (NavigationLink destination, browse mode only)

**Environment:** `AppTheme`

---

## ViewGameDetail

**Purpose:** Full game detail — best odds table (`GameOddsCard`), all-book odds expansion (`AllOddsSection`), team links, bet selection.

**Models:** `Odds`, `OddMany`, `Team`, `League`, `SelectedBet`

**Data source:** `OddsService`, `OddManyService`, `TeamService`, `LeagueService` — all fetched in parallel on `.task`.

**Used in:**
- `TabPicksView` (primary odds browsing destination)

**Sub-components:** `CardBet`, `GameOddsCard`, `AllOddsSection` (private), `ViewTeamBanner`, `ViewSched` (NavigationLink), `SheetConfirmBet`

**Environment:** `AppTheme`, `BetStore`, `@AppStorage("bettorId")`, `@AppStorage("selectedSyndicateId")`

---

## ViewSyndicate

**Purpose:** Syndicate detail page — top 10 standings, active bets, 10 most recent completed bets, admin edit access, Join League (running Opens and unstarted public syndicates), select/deselect as active syndicate.

**Models:** `Syndicate`, `Runner`

**Data source:** `RunnerService.fetchRunner(syndicateId:)` and `TxnService` on `.task`. `Syndicate` is passed in by parent.

**Used in:**
- `TabSyndicateView` (NavigationLink destination from the Opens row and syndicate list)
- `SheetSyndicateJoin` (public syndicate list)

**Sub-components:** `StandingsList`, `SyndicateBetRow`, `ViewSyndicateStandings`, `ViewSyndicateBets`, `SheetSyndicateEdit`, `SheetSyndicateStart`

**Environment:** `AppTheme`, `@AppStorage("bettorId")`, `@AppStorage("selectedSyndicateId")`, `@AppStorage("leagueSymbol")`, `@AppStorage("leagueColorName")`, `@AppStorage("leagueRank")`

---

## ViewSyndicateStandings

**Purpose:** Every runner in a syndicate, ranked. Also holds `StandingsList` and `RunnerRow`, shared with `ViewSyndicate`.

**Models:** `Runner`

**Data source:** Passed in by parent, already sorted — no network calls.

**Used in:**
- `ViewSyndicate` ("Full Standings", shown above 10 runners)

**Sub-components:** `StandingsList`, `RunnerRow`, `SheetRunner`

**Environment:** `AppTheme`, `@AppStorage("bettorId")`

---

## ViewSyndicateBets

**Purpose:** All of a syndicate's completed bets, a week at a time (every bet when the season has no weeks). Also holds `SyndicateBetRow`, shared with `ViewSyndicate`.

**Models:** `Syndicate`, `Txn`, `Runner`, `Week`

**Data source:** Bets and runners passed in by parent; weeks from `SyndicateWeeksStore` on `.task`.

**Used in:**
- `ViewSyndicate` ("All Bets", shown above 10 completed bets)

**Sub-components:** `WeekNavigationHeader`, `SyndicateBetRow`, `CardBetSlim`

**Environment:** `AppTheme`

---

## ViewPerformance

**Purpose:** The signed-in bettor's unit history — per-syndicate runner balances and per-league balances (moved out of `TabProfileView`).

**Models:** `Runner`, `Syndicate`, `BettorLeagueBalance`, `League`

**Data source:** `RunnerService`, `SyndicateService`, `BettorService.fetchLeagueBalances`, `LeagueService` — fetched in parallel on `.task(id: bettorId)`.

**Used in:**
- `TabProfileView` (Performance NavigationLink)

**Sub-components:** `CardUnitBreakdown`

**Environment:** `AppTheme`, `@AppStorage("bettorId")`

---

## Learn pages (`Tabs/Learn/`)

**Purpose:** Native versions of the website's Learn section (`web/main/app/learn`): `ViewLearnAbout`, `ViewLearnUnitLeague`, `ViewLearnTerms` (searchable glossary, data copied from `web/main/lib/terms.js`), `ViewLearnResource`, `ViewLearnFAQ`. Keep copy in sync with the web pages.

**Models:** `LearnSection` (enum driving the profile buttons), `LearnTerm`

**Data source:** Static content — no network calls.

**Used in:**
- `TabProfileView` (Learn section, one NavigationLink per `LearnSection`)

**Sub-components:** `LearnPage`, `LearnText` (inline markdown), `LearnHeading`, `LearnBullets`, `LearnCallout`, `LearnTable`, `NavCardRow` — all in `LearnComponents.swift`; `FilterChip`

**Environment:** `AppTheme`

---

## SheetSyndicateEdit

**Purpose:** Syndicate edit sheet — rename, pick symbol and color; shows join code for admins.

**Models:** `Syndicate`, `AccentOption`, `SyndicateOption`

**Data source:** `SyndicateService.updateSyndicate(...)` on submit. `Syndicate` passed in as `@Binding`.

**Used in:**
- `ViewSyndicate` (admin edit sheet)

**Sub-components:** None

**Environment:** `AppTheme`

---

## SheetSyndicateStart

**Purpose:** Admin's start-league sheet: which runners are covered (pro, free or pre-paid), which need paying for, a placeholder $1-per-runner paywall, and the start button.

**Models:** `Syndicate`, `Runner`

**Data source:** `RunnerService.fetchRunner(syndicateId:)` on `.task`; `SyndicateService.startSyndicate(...)` on submit.

**Used in:**
- `ViewSyndicate` (Start League button)

**Sub-components:** None

**Environment:** `AppTheme`, `@AppStorage("bettorId")`

---

## CardGame

**Purpose:** Single game row card — sport icon, away @ home matchup, one odds value for the selected bet type (ML / SPR / O/U, home side, accent-colored when it hits), score (FINAL) or scheduled time.

**Models:** `Game`, `Odds`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `TabPicksView` (Calendar section)
- `ViewLeagueSched` (schedule list)

**Sub-components:** None

**Environment:** `AppTheme`

---

## CardGameOddSingle

**Purpose:** Odds card for a single bet type (ML / SPR / O/U) — price capsules, implied probability, game time.

**Models:** `Odds`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `TabPicksView` (Slate section, when the odds-type toggle is set to ML / SPR / O/U instead of ALL)

**Sub-components:** None

**Environment:** `AppTheme`

---

## CardBet

**Purpose:** Bet detail banner — matchup, date/time, bet label (team + spread/total), price multiplier, optional unit count.

**Models:** `SelectedBet` (`Models/SelectedBet.swift`)

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `CardPlacedBet` (inner bet row)
- `CardPlacedParlay` (each parlay leg)
- `SheetConfirmBet` (top bet summary)
- `SheetConfirmParlay` (each selectable leg)

**Sub-components:** None

**Environment:** `AppTheme`

---

## CardPlacedBet

**Purpose:** Single placed-bet row with win/loss indicator and optional cancel confirmation.

**Models:** `Txn`, `SelectedBet`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `TabJuiceView` (active bet list, Slips segment)
- `TabProfileView` (Bet History section, `onCancel: nil`)

**Sub-components:** `CardBet`

**Environment:** `AppTheme`

---

## CardPlacedParlay

**Purpose:** Parlay card grouping all legs — combined odds, wager label, win/loss indicator, optional cancel confirmation.

**Models:** `Txn`, `SelectedBet`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `TabJuiceView` (active parlay groups, Slips segment)
- `TabProfileView` (Bet History section, `onCancel: nil`)

**Sub-components:** `CardBet`

**Environment:** `AppTheme`

---

## CardLeague

**Purpose:** Expandable league card — collapsed shows sport icon + name; expanded reveals Teams, Ranks, Sched, Odds option cells.

**Models:** `League`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `TabResearchView` (one per league)

**Sub-components:** `LeagueOptionCell` (private), `ViewTeamList` (NavigationLink destination)

**Environment:** `AppTheme`

---

## CardSyndicate

**Purpose:** Syndicate summary card with three `style`s — `.compact` (slim Syndicate tab row: symbol-height card with name and league symbol/year capsule, selected checkmark or chevron), `.regular` (detail banner with description and capsules, optional admin edit button), `.expanded` (detail banner with larger capsules, toggled by tapping the card).

**Models:** `Syndicate`, `League` (sport icon)

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `TabSyndicateView` (syndicate list and edit mode, `.compact`)
- `ViewSyndicate` (header banner, `.regular` / `.expanded`)

**Sub-components:** None

**Environment:** `AppTheme`

---

## SheetConfirmBet

**Purpose:** Bet placement modal for a single straight bet — wager unit stepper, syndicate + runner identity display, bookmark or submit.

**Models:** `SelectedBet`, `Runner`, `Syndicate`, `PlacedBet`

**Data source:** `RunnerService`, `SyndicateService` on `.task`. `SelectedBet` passed in by parent.

**Used in:**
- `ViewGameDetail` (sheet on bet tap)
- `TabPicksView` (bet tap, including bookmarked-bet tap)

**Sub-components:** `CardBet`, `SheetSyndicateSelector`, `SheetConfirmParlay`

**Environment:** `AppTheme`, `BetStore`, `@AppStorage("unitBalance")`

---

## SheetConfirmParlay

**Purpose:** Parlay placement modal — shows all bookmarked legs (or builds from a current bet), leg selection toggles, combined odds, wager stepper, submit.

**Models:** `SelectedBet?` (optional seed), `PlacedBet` (legs), `Runner`, `Syndicate`

**Data source:** `BetStore` for existing bookmarks; `RunnerService`, `SyndicateService` on `.task`. Optionally accepts `savedLegs: [PlacedBet]` pre-populated from bookmarks.

**Used in:**
- `SheetConfirmBet` (Add to Parlay action)
- `TabPicksView` (bookmarked parlay tap)

**Sub-components:** `CardBet`, `SheetSyndicateSelector`

**Environment:** `AppTheme`, `BetStore`, `@AppStorage("unitBalance")`

---

## CardBookmarkSingle / CardBookmarkParlay

**Purpose:** Bookmarked bets shown inline in `TabPicksView`'s "Bookmarks" capsule — straight bets (`CardBookmarkSingle`, wraps `CardBet`) and parlay groups (`CardBookmarkParlay`, header + per-leg `CardBet`). Tap opens the confirm sheet; long-press opens a confirmationDialog to remove the bookmark.

**Models:** `PlacedBet`

**Data source:** `BetStore` (local `UserDefaults`-backed). No network calls.

**Used in:**
- `TabPicksView` (Bookmarks capsule content)

**Sub-components:** `CardBet`

**Environment:** `AppTheme`

---

## CardOpens

**Purpose:** "Opens" title over one capsule per league (symbol, abbreviation, year), green while its Open is on and red otherwise, outlined when it's the active syndicate. The parent wraps each capsule in its own link or button.

**Models:** `LeagueOpen`, `Syndicate`

**Data source:** Passed in by parent (`SyndicateService.fetchLeagueOpens()`) — no network calls.

**Used in:**
- `TabSyndicateView` (opens `ViewSyndicate`)
- `SheetSyndicateSelector` (picks a joined Open)

**Sub-components:** None

---

## SheetSyndicateSelector

**Purpose:** Syndicate picker modal — Opens capsules on top (only joined ones can be picked), then the user's other syndicates. Sets the active syndicate in `@AppStorage`.

**Models:** `Syndicate`

**Data source:** `SyndicateService.fetchSyndicate(bettorId:)` and `fetchLeagueOpens()` on `.task`. Skips fetch when `bettorId == 0`.

**Used in:**
- `SharedToolbar` (active syndicate selector)
- `SheetConfirmBet` (syndicate selection before placing)
- `SheetConfirmParlay` (syndicate selection before placing)

**Sub-components:** `CardOpens`

**Environment:** `AppTheme`

**Bindings required:** `selectedSyndicateId`, `leagueSymbol`, `leagueColorName`, `leagueRank`

---

## SheetCreateSyndicate

**Purpose:** New syndicate creation form — name, a single required league (the server stores that league's current season `yr`), syndicate type, description, privacy toggle, password, symbol and color pickers.

**Models:** `AccentOption`, `SyndicateOption`

**Data source:** `SyndicateService.createSyndicate(...)` on submit. No initial fetch.

**Used in:**
- `TabSyndicateView` (Create button)

**Sub-components:** None

**Environment:** `AppTheme`

---

## SheetEditProfile

**Purpose:** Profile editing modal — custom display name, profile symbol, accent color; Apple ID sign-in link.

**Models:** `AccentOption`, `ProfileOption`

**Data source:** `BettorService.updateProfile(...)` on submit. Profile values read/written via `@AppStorage`.

**Used in:**
- `TabProfileView` (Edit button)

**Sub-components:** None

**Environment:** `AppTheme`, `@AppStorage("appleUserName")`, `@AppStorage("customUserName")`, `@AppStorage("profileSymbol")`, `@AppStorage("profileSaved")`

---

## SheetAddJuice

**Purpose:** Browse and choose available enhancements (CLV / Team / Edge) for the selected syndicate. Team-type cards show the `available_attr_value` (e.g. "Blue") and league abbreviation as badges, and tap through to `ViewTeamList` pre-filtered by the matching `conf`/`color`/`region`/`category` param; CLV/Edge cards confirm via `.confirmationDialog`. Every successful choice dismisses the sheet.

**Models:** `EnhanceOption`, `League`, `Team`

**Data source:** `EnhancementService.fetchOptions(bettorId:syndicateId:)` + `LeagueService.fetchLeagues()` in parallel on `.task`. Submits via `EnhancementService.chooseEnhancement(...)`.

**Used in:**
- `TabJuiceView` ("Add Juice" button, `onDismiss` triggers a juice-data refetch)

**Sub-components:** `EnhancementGroupHeader`, `CardEnhancement`, `ViewTeamList` (NavigationLink destination for team-type options)

**Environment:** `AppTheme`

---

## CardEnhancement

**Purpose:** Tile summarizing a single `EnhanceOption` — type badge, name, bet-type tag, description, and (for team-type options) a highlighted badge row showing `available_attr_value` (e.g. "Blue") plus the league abbreviation. Purely presentational — the parent wraps it in a `Button` or `NavigationLink` to handle the tap.

**Models:** `EnhanceOption`

**Data source:** Passed in by parent — no network calls.

**Used in:**
- `SheetAddJuice` (CLV/Team/Edge option rows)

**Sub-components:** `EnhancementTypeBadge`

**Environment:** `AppTheme`

---

## SheetJoinSyndicate

**Purpose:** Join-syndicate form — code entry + optional password, submits via `SyndicateService.joinSyndicate`.

**Models:** None (form-only)

**Data source:** `SyndicateService.joinSyndicate(bettorId:code:password:)` on submit.

**Used in:**
- `TabSyndicateView` (Join button)

**Sub-components:** None

**Environment:** `AppTheme`

---

## Shared dependencies

| Dependency | Purpose |
|---|---|
| `AppTheme` | Colors, fonts, backgrounds — required by every component |
| `BetStore` | Local bookmark storage — required by bet sheet components |
| `FilterChip` | Pill-shaped toggle chip — used in `ViewSched`, `ViewTeamList` |
| `CardBet` | Bet detail banner — used in `SheetConfirmBet`, `SheetConfirmParlay`, `CardPlacedBet`, `CardPlacedParlay` |
| `GameOddsCard` | Best-odds table for a game — used in `ViewGameDetail` |
| `SelectedBet` | View-facing bet model (`Models/SelectedBet.swift`) — bridges `Odds`/`Txn` → bet confirmation sheets |
| `ProfileOption` | Color/symbol helpers for bettor profiles — used in `ViewSyndicate`, `SheetSyndicateSelector` |
| `AccentOption` | Named accent color enum — used in syndicate and profile sheets |

---

## Mock data (`PreviewMocks.swift`)

All preview mock data lives in `PreviewMocks.swift` inside a `#if DEBUG` block. It is stripped from release builds.

| Name | Type | Description |
|---|---|---|
| `Mock.leagueNBA` | `League` | NBA (id 1) |
| `Mock.leagueNFL` | `League` | NFL (id 2) |
| `Mock.teamLAL` | `Team` | Lakers — Purple, West/Pacific |
| `Mock.teamBOS` | `Team` | Celtics — Green, East/Atlantic |
| `Mock.teamGSW` | `Team` | Warriors — Gold, West/Pacific |
| `Mock.teamsNBA` | `[Team]` | LAL, BOS, GSW |
| `Mock.syndicate` | `Syndicate` | "Sharp Unit" — public, Green, NFL 2026, sort 1 |
| `Mock.syndicate2` | `Syndicate` | "The Books" — private, Blue, NBA 2027, sort 2 |
| `Mock.syndicateHidden` | `Syndicate` | "Old Pucks" — private, Red, NHL 2025, hidden (`sortOrder: nil`) |
| `Mock.syndicates` | `[Syndicate]` | All three syndicates |
| `Mock.runnerAdmin` | `Runner` | bettorId 42, 250 balance, admin role |
| `Mock.runnerMember` | `Runner` | bettorId 77, 180 balance, member role |
| `Mock.runnerUnpaid` | `Runner` | bettorId 78, no pre-paid syndicates left |
| `Mock.runners` | `[Runner]` | All three runners |
| `Mock.selectedBetML` | `SelectedBet` | BOS @ LAL, ML, Away, 2.10 |
| `Mock.selectedBetSPR` | `SelectedBet` | BOS @ LAL, SPR, Away +5.5, 1.91 |
| `Mock.selectedBetOU` | `SelectedBet` | BOS @ LAL, O/U, Over 224.5, 1.91 |
| `Mock.placedBetML` | `PlacedBet` | Bookmarked ML, 2 units |
| `Mock.placedBetSPR` | `PlacedBet` | Bookmarked SPR, 1 unit |
| `Mock.parlayLegs` | `[PlacedBet]` | 2-leg parlay (ML + SPR) with shared `parlayGroupId` |
| `Mock.odds` | `Odds` | BOS @ LAL gameId 101 — full ML/SPR/O/U odds set |
| `Mock.oddMany` | `[OddMany]` | 3 individual book odds for the same game |
| `Mock.schedItems` | `[Sched]` | 3 LAL schedule entries (1 win, 1 upcoming, 1 loss) |
| `Mock.enhanceOptionCLV` | `EnhanceOption` | CLV enhancement, no team attribute |
| `Mock.enhanceOptionTeam` | `EnhanceOption` | Team "Color" enhancement, `availableAttrValue: "Blue"`, NBA |
| `Mock.enhanceOptionEdge` | `EnhanceOption` | Edge enhancement, no team attribute |
| `Mock.enhanceOptions` | `[EnhanceOption]` | All three enhancement types |
| `Mock.enhancedTeam` | `Enhanced` | Chosen team enhancement with `teamAbbr: "LAL"` |
| `Mock.enhanced` | `[Enhanced]` | `[enhancedTeam]` |
| `Mock.gameLive` | `Game` | BOS @ LAL — completed, BOS won 112–104 |
| `Mock.gameUpcoming` | `Game` | BOS @ LAL — upcoming, 6/10 7:30 PM |
| `Mock.games` | `[Game]` | Live and upcoming game |
| `Mock.txnML` | `Txn` | ML bet pending, 2 units, BOS @ LAL |
| `Mock.txnSPR` | `Txn` | SPR bet pending, 1 unit, BOS +5.5 @ LAL |
| `Mock.txnWon` | `Txn` | ML bet won, 2 units |
| `Mock.txnLost` | `Txn` | SPR bet lost, 1.5 units |
| `Mock.txnParlay` | `[Txn]` | 2-leg parlay — ML + SPR, parlay_id 99 |

To extend mock data, add new `static let` or `static var` properties to `enum Mock` inside `PreviewMocks.swift`. Use `#if DEBUG` extensions for any model that lacks a memberwise init (currently `Syndicate`).

---

## Adding a new component

1. Create the Swift file in `Views/Components/`.
2. Add a `#Preview("<ComponentName>")` block at the bottom of the file using `Mock.*` values.
3. If the component needs new model data not already in `PreviewMocks.swift`, add it there.
4. Add an entry to this README covering purpose, models, data source, parent usage, sub-components, and environment dependencies.
