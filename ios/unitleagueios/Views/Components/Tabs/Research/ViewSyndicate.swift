import SwiftUI

struct ViewSyndicate: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    @AppStorage("bettorId")            private var bettorId: Int = 0
    @AppStorage("selectedSyndicateId") private var selectedSyndicateId: Int = 0
    @AppStorage("leagueSymbol")        private var leagueSymbol: String = "person.circle.fill"
    @AppStorage("leagueColorName")     private var leagueColorName: String = AccentOption.allCases[0].rawValue
    @AppStorage("leagueRank")          private var leagueRank: Int = 0

    @State var syndicate: Syndicate
    var onJoined: (() -> Void)? = nil
    @State private var runners: [Runner] = []
    @State private var activeBets: [Txn] = []
    @State private var completedBets: [Txn] = []
    @State private var showEnhanced = true
    @State private var isLoading = false
    @State private var fetchError: String?
    @State private var showingEdit = false
    @State private var capsulesExpanded = false
    @State private var showingStart = false
    @State private var showingRules = false
    @State private var isJoiningPublic = false
    @State private var joinPublicError: String?
    @State private var selectedRunner: Runner?
    @State private var hasLoadedRunners = false

    /// Standings and completed bets show this many before linking to the full list.
    private static let previewCount = 10

    private var currentRunner: Runner? { runners.first(where: { $0.bettorId == bettorId }) }
    private var isAdmin: Bool { currentRunner?.role == "admin" }
    /// Opens take runners all season; other public syndicates only until they start.
    private var canJoinPublic: Bool {
        guard hasLoadedRunners, currentRunner == nil else { return false }
        return syndicate.isOpen ? !syndicate.isCompleted : syndicate.isPublic && !syndicate.isStarted
    }

    private var sortedRunners: [Runner] {
        runners.sorted { ($0.balance ?? 0) > ($1.balance ?? 0) }
    }

    /// Newest first.
    private var recentBets: [Txn] {
        completedBets.sorted { ($0.gameDate ?? "", $0.insertDt ?? "") > ($1.gameDate ?? "", $1.insertDt ?? "") }
    }

    var body: some View {
        ZStack {
            theme.appBackground(colorScheme).ignoresSafeArea()

            ScrollView {
                VStack(spacing: 20) {
                    syndicateBanner

                    if isLoading {
                        ProgressView()
                            .frame(maxWidth: .infinity)
                            .padding(.top, 20)
                    } else if let error = fetchError {
                        Text(error)
                            .font(.caption)
                            .foregroundStyle(.secondary)
                            .padding(.top, 20)
                    } else if !sortedRunners.isEmpty {
                        VStack(alignment: .leading, spacing: 8) {
                            Text("Standing")
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                                .padding(.horizontal, 4)

                            StandingsList(runners: Array(sortedRunners.prefix(Self.previewCount)), selectedRunner: $selectedRunner)

                            if sortedRunners.count > Self.previewCount {
                                moreLink("Full Standings") { ViewSyndicateStandings(runners: sortedRunners) }
                            }
                        }
                        .padding(.horizontal, 16)
                    }

                    if !activeBets.isEmpty {
                        VStack(alignment: .leading, spacing: 8) {
                            HStack {
                                Text("Active Bets")
                                    .font(.caption.weight(.semibold))
                                    .foregroundStyle(.secondary)
                                Spacer()
                                RowCapsuleButton(systemName: "bolt.batteryblock.fill", isSelected: showEnhanced, tint: theme.accent) {
                                    showEnhanced.toggle()
                                }
                            }
                            .padding(.horizontal, 4)

                            VStack(spacing: 8) {
                                ForEach(activeBets) { txn in
                                    betRow(txn)
                                }
                            }
                        }
                        .padding(.horizontal, 16)
                    }

                    if !completedBets.isEmpty {
                        VStack(alignment: .leading, spacing: 8) {
                            HStack {
                                Text("Completed Bets")
                                    .font(.caption.weight(.semibold))
                                    .foregroundStyle(.secondary)
                                Spacer()
                                RowCapsuleButton(systemName: "bolt.batteryblock.fill", isSelected: showEnhanced, tint: theme.accent) {
                                    showEnhanced.toggle()
                                }
                            }
                            .padding(.horizontal, 4)

                            VStack(spacing: 8) {
                                ForEach(recentBets.prefix(Self.previewCount)) { txn in
                                    betRow(txn)
                                }
                            }

                            if completedBets.count > Self.previewCount {
                                moreLink("All Bets") {
                                    ViewSyndicateBets(syndicate: syndicate, bets: recentBets, runners: runners)
                                }
                            }
                        }
                        .padding(.horizontal, 16)
                    }
                }
                .padding(.bottom, 32)
            }
        }
        .navigationTitle("")
        .navigationBarTitleDisplayMode(.inline)
        .toolbar {
            ToolbarItem(placement: .navigationBarTrailing) {
                HStack(spacing: 8) {
                    ToolbarCapsuleButton(label: "Rules") {
                        showingRules = true
                    }

                    if currentRunner != nil {
                        let isSelected = selectedSyndicateId == syndicate.syndicateId
                        Button {
                            if isSelected {
                                selectedSyndicateId = 0
                                leagueSymbol = "person.circle.fill"
                                leagueColorName = AccentOption.allCases[0].rawValue
                                leagueRank = 0
                            } else {
                                select()
                            }
                        } label: {
                            Image(systemName: isSelected ? "checkmark.circle.fill" : "circle")
                                .font(.title3)
                                .foregroundStyle(isSelected ? theme.accent : .secondary)
                        }
                    }
                }
            }
        }
        .task { await load() }
        .sheet(isPresented: $showingEdit) {
            SheetSyndicateEdit(syndicate: $syndicate)
        }
        .sheet(isPresented: $showingRules) {
            SheetSyndicateRules(syndicate: $syndicate, isAdmin: isAdmin)
        }
        .sheet(isPresented: $showingStart, onDismiss: { Task { await load() } }) {
            SheetSyndicateStart(syndicate: $syndicate)
        }
        .sheet(item: $selectedRunner, onDismiss: { Task { await load() } }) { runner in
            SheetRunner(runner: runner)
        }
    }

    private func joinLeague() async {
        guard let code = syndicate.code else {
            joinPublicError = "Missing syndicate code."
            return
        }
        isJoiningPublic = true
        joinPublicError = nil
        do {
            _ = try await SyndicateService().joinSyndicate(bettorId: bettorId, code: code)
            if selectedSyndicateId == 0 { select() }  // nothing picked yet, so bet here
            if let onJoined {
                onJoined()
            } else {
                await load()
            }
        } catch {
            joinPublicError = error.localizedDescription
        }
        isJoiningPublic = false
    }

    private var syndicateBanner: some View {
        VStack(alignment: .leading, spacing: 12) {
            // Tapping anywhere but the admin edit button enlarges the capsules.
            CardSyndicate(
                syndicate: syndicate,
                style: capsulesExpanded ? .expanded : .regular,
                onEdit: isAdmin ? { showingEdit = true } : nil
            )
            .contentShape(Rectangle())
            .onTapGesture {
                withAnimation(.snappy) { capsulesExpanded.toggle() }
            }

            if isAdmin && !syndicate.isStarted && !syndicate.isOpen {
                Button {
                    showingStart = true
                } label: {
                    Text("Start League")
                        .font(.subheadline.weight(.semibold))
                        .foregroundStyle(theme.accent)
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 10)
                        .background(theme.accent.opacity(0.12))
                        .clipShape(Capsule())
                }
            }

            if canJoinPublic {
                if let err = joinPublicError {
                    Text(err)
                        .font(.caption)
                        .foregroundStyle(.red)
                }
                Button {
                    Task { await joinLeague() }
                } label: {
                    HStack(spacing: 6) {
                        if isJoiningPublic {
                            ProgressView().scaleEffect(0.7)
                        }
                        Text("Join League")
                            .font(.subheadline.weight(.semibold))
                            .foregroundStyle(theme.accent)
                    }
                    .frame(maxWidth: .infinity)
                    .padding(.vertical, 10)
                    .background(theme.accent.opacity(0.12))
                    .clipShape(Capsule())
                }
                .disabled(isJoiningPublic)
            }
        }
        .padding(.horizontal, 16)
        .padding(.top, 16)
    }

    private func betRow(_ txn: Txn) -> some View {
        SyndicateBetRow(txn: txn, runner: runners.first { $0.bettorId == txn.bettorId }, showEnhanced: showEnhanced)
    }

    private func moreLink<Destination: View>(_ title: String, @ViewBuilder destination: () -> Destination) -> some View {
        NavigationLink(destination: destination()) {
            Text(title)
                .font(.subheadline.weight(.semibold))
                .foregroundStyle(theme.accent)
                .frame(maxWidth: .infinity)
                .padding(.vertical, 10)
                .background(theme.accent.opacity(0.12))
                .clipShape(Capsule())
        }
    }

    /// Makes this the active syndicate new bets go to.
    private func select() {
        selectedSyndicateId = syndicate.syndicateId
        leagueSymbol = syndicate.symbol ?? "person.3.fill"
        leagueColorName = syndicate.color ?? AccentOption.allCases[0].rawValue
        leagueRank = rankInSyndicate()
    }

    private func rankInSyndicate() -> Int {
        let sorted = runners.sorted { ($0.balance ?? 0) > ($1.balance ?? 0) }
        if let idx = sorted.firstIndex(where: { $0.bettorId == bettorId }) {
            return idx + 1
        }
        return 0
    }

    private func load() async {
        isLoading = runners.isEmpty  // a reload keeps the list, and the scroll position
        fetchError = nil
        do {
            async let runnersTask = RunnerService().fetchRunner(syndicateId: syndicate.syndicateId)
            async let betsTask = TxnService().fetchActiveBets(syndicateId: syndicate.syndicateId)
            async let completedTask = TxnService().fetchCompletedBets(syndicateId: syndicate.syndicateId)
            runners = try await runnersTask
            hasLoadedRunners = true
            activeBets = (try? await betsTask) ?? []
            // /mart/txn also returns unit grants and ungraded bets.
            completedBets = ((try? await completedTask) ?? []).filter { $0.txnType != "unit" && $0.won != nil }
            if selectedSyndicateId == syndicate.syndicateId {
                leagueRank = rankInSyndicate()
            }
        } catch {
            fetchError = error.localizedDescription
        }
        isLoading = false
    }
}

#if DEBUG
#Preview("ViewSyndicate") {
    NavigationStack {
        ViewSyndicate(syndicate: Mock.syndicate)
    }
    .environmentObject(AppTheme())
}
#endif
