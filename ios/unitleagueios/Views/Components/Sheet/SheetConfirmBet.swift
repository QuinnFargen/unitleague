//
//  BetConfirmationSheet.swift
//  unitleagueios
//
//  Created by Quinn Fargen on 5/23/26.
//
//  Used in ViewGameDetail

import SwiftUI

struct SheetConfirmBet: View {
    @EnvironmentObject private var theme: AppTheme
    @EnvironmentObject private var betStore: BetStore
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.dismiss) private var dismiss

    let bet: SelectedBet
    let bettorId: Int
    let syndicateId: Int

    @State private var wagerUnits: Double = 1.0
    @State private var runner: Runner?
    @State private var syndicate: Syndicate?
    @State private var enhancements: [Enhanced] = []
    @State private var showingParlay = false
    @State private var localSyndicateId: Int = 0
    @State private var showingSyndicateSelector = false
    @State private var selectorSymbol: String = "house.fill"
    @State private var selectorColorName: String = ""
    @State private var selectorRank: Int = 0

    @AppStorage("profileSymbol") private var profileSymbol: String = ProfileOption.symbols[0]
    @AppStorage("customUserName") private var customUserName: String = ""

    private let runnerService = RunnerService()
    private let syndicateService = SyndicateService()
    private let enhancementService = EnhancementService()
    private let txnService = TxnService()

    private var relevantTeamIds: [Int] {
        if bet.type == "O/U" {
            return [bet.awayTeamId, bet.homeTeamId].compactMap { $0 }
        }
        guard bet.type == "ML" || bet.type == "SPR" else { return [] }
        if let team = bet.team {
            if team == bet.homeAbbr { return [bet.homeTeamId].compactMap { $0 } }
            if team == bet.awayAbbr { return [bet.awayTeamId].compactMap { $0 } }
        }
        if bet.side == "Away" { return [bet.awayTeamId].compactMap { $0 } }
        if bet.side == "Home" { return [bet.homeTeamId].compactMap { $0 } }
        return []
    }
    private var teamBonus: Int {
        relevantTeamIds.reduce(0) { total, teamId in
            total + (enhancements.first { $0.enhancementType == "team" && $0.teamId == teamId }?.level ?? 0)
        }
    }
    private var priceMultiplier: Double {
        let clv = enhancements.first { $0.enhancementType == "clv" && $0.name == bet.type }
        return Enhanced.clvMultiplier(level: clv?.level)
    }
    private var teamJuice: [Enhanced] {
        enhancements
            .filter { $0.enhancementType == "team" && relevantTeamIds.contains($0.teamId) }
            .sorted { $0.name < $1.name }
    }
    private var clvJuice: [Enhanced] {
        enhancements.filter { $0.enhancementType == "clv" }
    }
    private var effectivePrice: Double { bet.price * priceMultiplier }
    private var totalRiskedUnits: Double { wagerUnits + Double(teamBonus) }
    private var potentialReturn: Double { totalRiskedUnits * effectivePrice }
    private var impliedPct: String {
        guard effectivePrice > 0 else { return "—" }
        return "\(Int((1.0 / effectivePrice * 100.0).rounded()))%"
    }

    private var blockReason: String? {
        BetGuard.blockReason(legs: [(bet.gameTime, bet.leagueId)], syndicate: syndicate)
    }

    private func wagerLabel(_ units: Double) -> String {
        units == 0.5 ? "½" : String(format: "%.4g", units)
    }

    var body: some View {
        NavigationStack {
            ZStack {
                theme.appBackground(colorScheme).ignoresSafeArea()

                ScrollView {
                    VStack(spacing: 16) {

                        CardBet(bet: bet, priceMultiplier: priceMultiplier != 1.0 ? priceMultiplier : nil)

                        // Syndicate + Runner identity (shared selector — one tap updates both)
                        Button {
                            showingSyndicateSelector = true
                        } label: {
                            ZStack {
                                HStack(spacing: 8) {
                                    Image(systemName: syndicate?.symbol ?? "house.fill")
                                        .font(.body)
                                        .foregroundStyle(ProfileOption.color(for: syndicate?.color ?? ""))
                                    Text(syndicate?.name ?? "Syndicate")
                                        .font(.caption.weight(.semibold))
                                        .foregroundStyle(theme.primaryText(colorScheme))
                                        .lineLimit(1)
                                    Text("-")
                                        .font(.caption.weight(.semibold))
                                        .foregroundStyle(.secondary)
                                    Image(systemName: runner?.symbol ?? "person.fill")
                                        .font(.body)
                                        .foregroundStyle(ProfileOption.color(for: runner?.color ?? ""))
                                    Text(runner?.profileName ?? "Runner")
                                        .font(.caption.weight(.semibold))
                                        .foregroundStyle(theme.primaryText(colorScheme))
                                        .lineLimit(1)
                                }

                                HStack {
                                    Spacer()
                                    Image(systemName: "chevron.up.chevron.down")
                                        .font(.caption2)
                                        .foregroundStyle(.secondary)
                                }
                            }
                        }
                        .buttonStyle(.plain)
                        .padding(.horizontal, 16)
                        .padding(.vertical, 12)
                        .background(theme.cardBackground(colorScheme))
                        .clipShape(RoundedRectangle(cornerRadius: 14))

                        // Balance
                        HStack {
                            Text("Current Balance")
                                .font(.subheadline)
                                .foregroundStyle(.secondary)
                            Spacer()
                            HStack(spacing: 3) {
                                Text(wagerLabel(runner?.balance ?? 0))
                                Image(systemName: "nairasign.circle.fill")
                            }
                            .font(.subheadline.weight(.semibold))
                            .foregroundStyle(theme.primaryText(colorScheme))
                        }
                        .padding(.horizontal, 16)
                        .padding(.vertical, 12)
                        .background(theme.cardBackground(colorScheme))
                        .clipShape(RoundedRectangle(cornerRadius: 14))

                        // Wager stepper
                        HStack(spacing: 0) {
                            Button {
                                wagerUnits = max(0.5, wagerUnits - 0.5)
                            } label: {
                                Image(systemName: "minus.circle.fill")
                                    .font(.largeTitle)
                                    .foregroundStyle(wagerUnits <= 0.5 ? theme.loss.opacity(0.3) : theme.loss)
                            }
                            .buttonStyle(.plain)
                            .disabled(wagerUnits <= 0.5)

                            Spacer()

                            VStack(spacing: 2) {
                                HStack(spacing: 6) {
                                    Text(wagerLabel(wagerUnits))
                                        .font(.title2.weight(.bold))
                                        .foregroundStyle(theme.primaryText(colorScheme))
                                    if teamBonus > 0 {
                                        Text("+ \(teamBonus)")
                                            .font(.title2.weight(.bold))
                                            .foregroundStyle(theme.win)
                                    }
                                }
                                HStack(spacing: 3) {
                                    Text("Units")
                                    Image(systemName: "nairasign.circle.fill")
                                }
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                            }

                            Spacer()

                            Button {
                                wagerUnits += 0.5
                            } label: {
                                Image(systemName: "plus.circle.fill")
                                    .font(.largeTitle)
                                    .foregroundStyle(theme.win)
                            }
                            .buttonStyle(.plain)
                        }
                        .padding(.horizontal, 16)
                        .padding(.vertical, 12)
                        .background(theme.cardBackground(colorScheme))
                        .clipShape(RoundedRectangle(cornerRadius: 14))

                        // Summary banner
                        HStack(spacing: 0) {
                            summaryCell("Risked") {
                                HStack(spacing: 3) {
                                    Text(wagerLabel(totalRiskedUnits))
                                    Image(systemName: "nairasign.circle.fill")
                                }
                                .font(.subheadline.weight(.semibold))
                                .foregroundStyle(theme.primaryText(colorScheme))
                            }
                            Divider().frame(height: 36)
                            summaryCell("Price") {
                                HStack(alignment: .firstTextBaseline, spacing: 2) {
                                    Text(String(format: "%.2f", effectivePrice))
                                    Text("x").font(.caption.weight(.semibold))
                                }
                                .font(.subheadline.weight(.semibold))
                                .foregroundStyle(theme.accent)
                            }
                            Divider().frame(height: 36)
                            summaryCell("Return") {
                                HStack(spacing: 3) {
                                    Text(wagerLabel(potentialReturn))
                                    Image(systemName: "nairasign.circle.fill")
                                }
                                .font(.subheadline.weight(.semibold))
                                .foregroundStyle(theme.primaryText(colorScheme))
                            }
                            Divider().frame(height: 36)
                            summaryCell("Implied") {
                                Text(impliedPct)
                                    .font(.subheadline.weight(.semibold))
                                    .foregroundStyle(.secondary)
                            }
                        }
                        .padding(.vertical, 14)
                        .background(theme.cardBackground(colorScheme))
                        .clipShape(RoundedRectangle(cornerRadius: 14))

                        // Submit
                        Button {
                            let b = bettorId, s = localSyndicateId, h = bet.betHash, u = wagerUnits, p = bet.price, d = bet.gameDate
                            let pe = priceMultiplier != 1.0 ? effectivePrice : nil
                            let ue = teamBonus > 0 ? totalRiskedUnits : nil
                            Task { try? await txnService.submitBet(bettorId: b, syndicateId: s, betHash: h, unit: u, price: p, gameDt: d, priceEnhanced: pe, unitEnhanced: ue) }
                            dismiss()
                        } label: {
                            HStack(spacing: 6) {
                                Image(systemName: "lock.fill")
                                Text(blockReason ?? "Submit Bet")
                            }
                            .font(.body.weight(.semibold))
                            .foregroundStyle(blockReason == nil ? theme.accent : theme.accent.opacity(0.4))
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 14)
                            .background(theme.accent.opacity(blockReason == nil ? 0.12 : 0.06))
                            .clipShape(RoundedRectangle(cornerRadius: 12))
                        }
                        .disabled(blockReason != nil)

                        // Bookmark
                        Button {
                            betStore.bookmark(PlacedBet(from: bet, units: wagerUnits, bettorId: bettorId, syndicateId: localSyndicateId))
                            dismiss()
                        } label: {
                            HStack(spacing: 6) {
                                Image(systemName: "bookmark.fill")
                                Text("Bookmark")
                            }
                            .font(.body.weight(.semibold))
                            .foregroundStyle(.secondary)
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 14)
                            .background(Color.secondary.opacity(0.10))
                            .clipShape(RoundedRectangle(cornerRadius: 12))
                        }

                        juiceSection
                    }
                    .padding(.horizontal, 20)
                    .padding(.vertical, 16)
                }
            }
            .navigationTitle("Confirm Bet")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") { dismiss() }
                }
                if betStore.bookmarks.contains(where: { $0.parlayGroupId == nil }) {
                    ToolbarItem(placement: .confirmationAction) {
                        Button("Parlay") { showingParlay = true }
                            .fontWeight(.semibold)
                            .foregroundStyle(theme.accent)
                    }
                }
            }
            .sheet(isPresented: $showingParlay) {
                SheetConfirmParlay(
                    currentBet: bet,
                    bettorId: bettorId,
                    syndicateId: localSyndicateId,
                    onSubmit: { dismiss() }
                )
            }
            .sheet(isPresented: $showingSyndicateSelector) {
                SheetSyndicateSelector(
                    bettorId: bettorId,
                    selectedSyndicateId: $localSyndicateId,
                    leagueSymbol: $selectorSymbol,
                    leagueColorName: $selectorColorName,
                    leagueRank: $selectorRank
                )
            }
            .task {
                localSyndicateId = syndicateId
                await fetchIdentity()
            }
            .onChange(of: localSyndicateId) {
                Task { await fetchIdentity() }
            }
        }
    }

    private func fetchIdentity() async {
        let sid = localSyndicateId
        if sid == 0 {
            syndicate = Syndicate(
                syndicateId: 0, name: "Solo Loser", isPublic: false,
                createdByBettorId: bettorId, symbol: profileSymbol, color: theme.accentOption.rawValue
            )
            runner = Runner(
                runnerId: 0, bettorId: bettorId, syndicateId: 0, role: "solo",
                active: true, balance: nil,
                profileName: customUserName.isEmpty ? nil : customUserName,
                symbol: profileSymbol, color: theme.accentOption.rawValue
            )
            enhancements = (try? await enhancementService.fetchEnhanced(bettorId: bettorId, syndicateId: sid)) ?? []
            return
        }
        async let runnerTask    = try? runnerService.fetchRunner(bettorId: bettorId, syndicateId: sid)
        async let syndicateTask = try? syndicateService.fetchSyndicate(syndicateId: sid, bettorId: nil)
        async let enhancedTask  = try? enhancementService.fetchEnhanced(bettorId: bettorId, syndicateId: sid)
        let (runners, syndicates, enhanced) = await (runnerTask, syndicateTask, enhancedTask)
        runner       = runners?.first
        syndicate    = syndicates?.first
        enhancements = enhanced ?? []
    }

    /// The CLV and Team Juice that apply to this bet, laid out like `TabJuiceView`.
    @ViewBuilder
    private var juiceSection: some View {
        if CLVLevelLine.order.contains(bet.type) || !teamJuice.isEmpty {
            VStack(alignment: .leading, spacing: 10) {
                Label("Juice", systemImage: "syringe.fill")
                    .font(.subheadline.weight(.bold))
                    .foregroundStyle(theme.primaryText(colorScheme))

                if !teamJuice.isEmpty {
                    let teamsByLeague = Dictionary(grouping: teamJuice, by: { $0.leagueId ?? 0 })
                    ForEach(teamsByLeague.keys.sorted(), id: \.self) { lid in
                        HStack(alignment: .center, spacing: 12) {
                            Image(systemName: League.sportIcon(for: lid))
                                .font(.title2)
                                .foregroundStyle(theme.primaryText(colorScheme))
                                .frame(width: 44, height: 44)
                                .background(theme.cardBackground(colorScheme))
                                .clipShape(RoundedRectangle(cornerRadius: 10))

                            ScrollView(.horizontal, showsIndicators: false) {
                                HStack(spacing: 8) {
                                    ForEach(teamsByLeague[lid] ?? []) { item in
                                        TeamLevelCapsule(item: item)
                                    }
                                }
                            }
                        }
                    }
                }

                if CLVLevelLine.order.contains(bet.type) {
                    CLVLevelLine(items: clvJuice, names: [bet.type])
                }
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .padding(.top, 4)
        }
    }

    @ViewBuilder
    private func summaryCell(_ label: String, @ViewBuilder value: () -> some View) -> some View {
        VStack(spacing: 4) {
            value()
            Text(label)
                .font(.caption2)
                .foregroundStyle(.secondary)
        }
        .frame(maxWidth: .infinity)
    }
}

#if DEBUG
#Preview("SheetConfirmBet – ML") {
    Color.clear.sheet(isPresented: .constant(true)) {
        SheetConfirmBet(
            bet: Mock.selectedBetML,
            bettorId: 42,
            syndicateId: 1
        )
        .environmentObject(AppTheme())
        .environmentObject(BetStore())
    }
}

#Preview("SheetConfirmBet – SPR") {
    Color.clear.sheet(isPresented: .constant(true)) {
        SheetConfirmBet(
            bet: Mock.selectedBetSPR,
            bettorId: 42,
            syndicateId: 1
        )
        .environmentObject(AppTheme())
        .environmentObject(BetStore())
    }
}
#endif
