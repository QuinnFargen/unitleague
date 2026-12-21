import SwiftUI

/// All of a syndicate's completed bets, a week at a time. Opened from `ViewSyndicate`, which only shows the last 10.
struct ViewSyndicateBets: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    let syndicate: Syndicate
    /// Graded bets, newest first.
    let bets: [Txn]
    let runners: [Runner]

    @StateObject private var weeksStore = SyndicateWeeksStore()
    @State private var selectedWeekId: Int?
    @State private var showEnhanced = true

    /// Parlays have no `week_id`, so they're placed by game date.
    private func weekId(for txn: Txn) -> Int? {
        if let id = txn.weekId { return id }
        guard let date = txn.gameDate else { return nil }
        return weeksStore.weeks.first { $0.weekStartDt <= date && date <= $0.weekEndDt }?.weekId
    }

    /// Without weeks (e.g. the season is over) every bet is listed.
    private var shownBets: [Txn] {
        selectedWeekId == nil ? bets : bets.filter { weekId(for: $0) == selectedWeekId }
    }

    /// Falls back to the leagues actually bet on when an older syndicate has no `league_id`.
    private var leagueIds: [Int]? {
        if let id = syndicate.leagueId { return [id] }
        let fromBets = Set(bets.compactMap(\.leagueId))
        return fromBets.isEmpty ? nil : Array(fromBets)
    }

    var body: some View {
        let runnerByBettor = Dictionary(runners.map { ($0.bettorId, $0) }, uniquingKeysWith: { first, _ in first })
        ZStack {
            theme.appBackground(colorScheme).ignoresSafeArea()

            ScrollView {
                VStack(spacing: 8) {
                    HStack {
                        if selectedWeekId != nil {
                            WeekNavigationHeader(weeks: weeksStore.weeks, selectedWeekId: $selectedWeekId)
                        }
                        Spacer()
                        RowCapsuleButton(systemName: "bolt.batteryblock.fill", isSelected: showEnhanced, tint: theme.accent) {
                            showEnhanced.toggle()
                        }
                    }

                    LazyVStack(spacing: 8) {
                        ForEach(shownBets) { txn in
                            SyndicateBetRow(txn: txn, runner: runnerByBettor[txn.bettorId], showEnhanced: showEnhanced)
                        }
                    }

                    if shownBets.isEmpty {
                        Text("No completed bets this week.")
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                            .padding(.top, 20)
                    }
                }
                .padding(16)
            }
        }
        .navigationTitle("Completed Bets")
        .navigationBarTitleDisplayMode(.inline)
        .task {
            await weeksStore.load(syndicateId: syndicate.syndicateId, leagueIds: leagueIds)
            guard selectedWeekId == nil else { return }
            let withBets = Set(bets.compactMap(weekId(for:)))
            selectedWeekId = weeksStore.weeks.last { withBets.contains($0.weekId) }?.weekId
        }
    }
}

/// One bet line, linking to its game when it has one (parlays don't).
struct SyndicateBetRow: View {
    let txn: Txn
    let runner: Runner?
    let showEnhanced: Bool

    var body: some View {
        let card = CardBetSlim(txn: txn, runner: runner, showEnhanced: showEnhanced)
        if let gameId = txn.gameId {
            NavigationLink {
                ViewGameDetailLoader(gameId: gameId)
            } label: {
                card
            }
            .buttonStyle(.plain)
        } else {
            card
        }
    }
}

#if DEBUG
#Preview("ViewSyndicateBets") {
    NavigationStack {
        ViewSyndicateBets(syndicate: Mock.syndicate, bets: [Mock.txnWon, Mock.txnLost], runners: Mock.runners)
    }
    .environmentObject(AppTheme())
}
#endif
