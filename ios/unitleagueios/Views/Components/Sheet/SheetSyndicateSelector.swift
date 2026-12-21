//
//  SyndicateSelectorSheet.swift
//  unitleagueios
//
//  Created by Quinn Fargen on 5/23/26.
//
//  Used in SharedToolbar


import SwiftUI

struct SheetSyndicateSelector: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.dismiss) private var dismiss

    let bettorId: Int
    @Binding var selectedSyndicateId: Int
    @Binding var leagueSymbol: String
    @Binding var leagueColorName: String
    @Binding var leagueRank: Int

    @State private var syndicates: [Syndicate] = []
    @State private var leagueOpens: [LeagueOpen] = []
    @State private var joinedOpenIds: Set<Int> = []
    @State private var myRunners: [Int: Runner] = [:]
    @State private var isLoading = false
    @State private var fetchError: String?

    var body: some View {
        NavigationStack {
            ZStack {
                theme.appBackground(colorScheme).ignoresSafeArea()

                if isLoading {
                    ProgressView()
                } else if let error = fetchError {
                    Text(error)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                        .padding()
                } else {
                    VStack(alignment: .leading, spacing: 10) {
                        if !leagueOpens.isEmpty {
                            CardOpens(leagueOpens: leagueOpens, selectedSyndicateId: selectedSyndicateId) { open, capsule in
                                // Bets need a runner, so an Open must be joined from the Syndicate tab first.
                                let hasJoined = open.map { joinedOpenIds.contains($0.syndicateId) } ?? false
                                Button { if let open { select(open) } } label: { capsule }
                                    .buttonStyle(.plain)
                                    .disabled(!hasJoined)
                                    .accessibilityHint(hasJoined || open == nil ? "" : "Join from the Syndicate tab first")
                            }
                            .padding(.horizontal, 20)
                            .padding(.top, 16)
                        }

                        if syndicates.isEmpty {
                            Text(joinedOpenIds.isEmpty
                                 ? "Join an Open or a syndicate from the Syndicate tab to start betting."
                                 : "You're not in any other syndicates.")
                                .font(.subheadline)
                                .foregroundStyle(.secondary)
                                .multilineTextAlignment(.center)
                                .padding(32)
                                .frame(maxWidth: .infinity, maxHeight: .infinity)
                        } else {
                            Text("Syndicates")
                                .font(.headline)
                                .foregroundStyle(.secondary)
                                .padding(.horizontal, 20)
                                .padding(.top, 10)

                            List {
                                ForEach(syndicates) { syndicate in
                                    let iconName = syndicate.symbol ?? "person.3.fill"
                                    let iconColor = ProfileOption.color(for: syndicate.color ?? "")
                                    Button {
                                        select(syndicate)
                                    } label: {
                                        HStack(spacing: 14) {
                                            Image(systemName: iconName)
                                                .font(.title2)
                                                .foregroundStyle(iconColor)
                                                .frame(width: 40, height: 40)

                                            VStack(alignment: .leading, spacing: 2) {
                                                Text(syndicate.name)
                                                    .foregroundStyle(theme.primaryText(colorScheme))

                                                HStack(spacing: 4) {
                                                    if let mine = myRunners[syndicate.syndicateId] {
                                                        Image(systemName: mine.symbol ?? "person.fill")
                                                        Text(mine.profileName ?? "")
                                                    }
                                                    if let leagueId = syndicate.leagueId {
                                                        tagCapsule {
                                                            Image(systemName: League.sportIcon(for: leagueId))
                                                            if let yr = syndicate.yr { Text(String(yr)) }
                                                        }
                                                    }
                                                    if let type = syndicate.syndicateType {
                                                        tagCapsule { Text(type) }
                                                    }
                                                }
                                                .font(.caption2)
                                                .foregroundStyle(.secondary)
                                            }

                                            Spacer()

                                            if selectedSyndicateId == syndicate.syndicateId {
                                                Image(systemName: "checkmark")
                                                    .foregroundStyle(theme.accent)
                                            }
                                        }
                                    }
                                }
                            }
                            .listStyle(.plain)
                            .scrollContentBackground(.hidden)
                        }
                    }
                }
            }
            .navigationTitle("Select Syndicate")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") { dismiss() }
                }
            }
            .task { await load() }
        }
    }

    private func select(_ syndicate: Syndicate) {
        selectedSyndicateId = syndicate.syndicateId
        leagueSymbol = syndicate.symbol ?? "person.3.fill"
        leagueColorName = syndicate.color ?? AccentOption.allCases[0].rawValue
        leagueRank = 0
        dismiss()
    }

    /// Matches `CardSyndicate`'s compact tag capsules.
    private func tagCapsule<Content: View>(@ViewBuilder _ content: () -> Content) -> some View {
        HStack(spacing: 3) { content() }
            .font(.caption2.weight(.semibold))
            .padding(.horizontal, 6)
            .padding(.vertical, 2)
            .background(theme.cardBackgroundProminent(colorScheme))
            .clipShape(Capsule())
    }

    private func load() async {
        guard bettorId > 0 else { return }
        isLoading = true
        fetchError = nil
        do {
            async let syndicatesTask = SyndicateService().fetchSyndicate(bettorId: bettorId)
            async let runnersTask = RunnerService().fetchRunner(bettorId: bettorId)
            async let opensTask = SyndicateService().fetchLeagueOpens()
            let raw = try await syndicatesTask
            leagueOpens = try await opensTask
            joinedOpenIds = Set(raw.filter(\.isOpen).map(\.syndicateId))
            var seen = Set<Int>()
            // Hidden syndicates (hidden in the Syndicate tab) can't be picked, so no bets go to them.
            syndicates = raw
                .filter { !$0.isHidden && !$0.isOpen && seen.insert($0.syndicateId).inserted }
                .sorted { ($0.sortOrder ?? .max, $0.syndicateId) < ($1.sortOrder ?? .max, $1.syndicateId) }
            let runners = (try? await runnersTask) ?? []
            myRunners = Dictionary(runners.map { ($0.syndicateId, $0) }, uniquingKeysWith: { first, _ in first })
        } catch {
            fetchError = error.localizedDescription
        }
        isLoading = false
    }
}

#Preview("SheetSyndicateSelector") {
    Color.clear.sheet(isPresented: .constant(true)) {
        SheetSyndicateSelector(
            bettorId: 0,
            selectedSyndicateId: .constant(1),
            leagueSymbol: .constant("chart.line.uptrend.xyaxis"),
            leagueColorName: .constant("Green"),
            leagueRank: .constant(2)
        )
        .environmentObject(AppTheme())
    }
}
