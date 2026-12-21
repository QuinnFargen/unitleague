import SwiftUI

// MARK: - GameOddsCard

struct CardGameOdds: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    let odd: Odds
    var teamLevels: [Int: Int] = [:]
    var showJuiceCapsule: Bool = false
    let onBetSelected: (SelectedBet) -> Void

    private let colW: CGFloat = 58
    private let scoreW: CGFloat = 36

    private let timeInputFormatter: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withColonSeparatorInTimeZone]
        return f
    }()

    private let timeOutputFormatter: DateFormatter = {
        let f = DateFormatter()
        f.dateFormat = "h:mm a"
        return f
    }()

    private var formattedTime: String? {
        guard let raw = odd.gameTime,
              let date = timeInputFormatter.date(from: raw) else { return nil }
        return timeOutputFormatter.string(from: date)
    }

    private var awayIsFav: Bool { (odd.sprAwayPoints ?? 1) < 0 }

    private var scores: (away: Int, home: Int)? {
        guard let margin = odd.margin, let total = odd.total, let winner = odd.winner else { return nil }
        let hi = (total + margin) / 2.0
        let lo = (total - margin) / 2.0
        if winner == odd.homeAbbr {
            return (away: Int(lo.rounded()), home: Int(hi.rounded()))
        } else {
            return (away: Int(hi.rounded()), home: Int(lo.rounded()))
        }
    }

    private func oddsCapsuleColor(_ price: Double, betHash: String?, won: Bool?) -> Color {
        guard betHash != nil else { return theme.accent.opacity(0.2) }
        if let won { return won ? theme.accent.opacity(0.7) : theme.chipUnselected(colorScheme) }
        let distance = min(abs(price - 2.0) * 0.5, 0.85)
        let base = price < 2.0 ? theme.win : theme.loss
        return base.opacity(0.15 + distance)
    }

    @ViewBuilder
    private func scoreText(_ value: Int) -> some View {
        Text("\(value)")
            .font(.caption.weight(.semibold))
            .foregroundStyle(theme.primaryText(colorScheme))
            .frame(width: scoreW)
    }

    @ViewBuilder
    private func teamAbbrCapsule(_ abbr: String, teamId: Int) -> some View {
        let level = teamLevels[teamId]
        let highlighted = showJuiceCapsule && level != nil

        NavigationLink {
            ViewSchedLoader(teamId: teamId, leagueId: odd.leagueId)
        } label: {
            HStack(spacing: 4) {
                TeamIcon(teamId: teamId)
                    .frame(width: 18, height: 18)
                Text(abbr)
                    .font(.subheadline.weight(.semibold))
                    .foregroundStyle(highlighted ? theme.accent : theme.primaryText(colorScheme))
                if showJuiceCapsule, let level {
                    Text("\(level)")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Image(systemName: "nairasign.circle.fill")
                        .font(.caption)
                        .foregroundStyle(theme.accent)
                }
            }
            .lineLimit(1)
            .padding(.horizontal, 10)
            .padding(.vertical, 4)
            .background(theme.cardBackground(colorScheme))
            .clipShape(Capsule())
        }
        .buttonStyle(.plain)
    }

    @ViewBuilder
    private func priceCapsule(_ price: Double?, subtitle: String = "", betHash: String? = nil, won: Bool? = nil, onTap: (() -> Void)? = nil) -> some View {
        if let p = price {
            if betHash != nil, let onTap {
                Button(action: onTap) {
                    priceCapsuleLabel(p, display: OddsFormatting.formatPrice(p), subtitle: subtitle, betHash: betHash, won: won)
                }
                .buttonStyle(.plain)
            } else {
                priceCapsuleLabel(p, display: OddsFormatting.formatPrice(p), subtitle: subtitle, betHash: betHash, won: won)
            }
        } else {
            Text("—")
                .font(.caption)
                .foregroundStyle(.secondary)
                .frame(width: colW)
        }
    }

    @ViewBuilder
    private func priceCapsuleLabel(_ price: Double, display: String, subtitle: String, betHash: String?, won: Bool?) -> some View {
        VStack(spacing: 1) {
            Text(display)
                .font(.caption.weight(.semibold))
                .foregroundStyle(theme.primaryText(colorScheme))
            if !subtitle.isEmpty {
                Text(subtitle)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
            }
        }
        .padding(.horizontal, 8)
        .padding(.vertical, 4)
        .frame(width: colW)
        .background(oddsCapsuleColor(price, betHash: betHash, won: won))
        .clipShape(RoundedRectangle(cornerRadius: 8))
    }

    @ViewBuilder
    private func completedValueText(_ text: String) -> some View {
        Text(text)
            .font(.caption.weight(.semibold))
            .foregroundStyle(theme.primaryText(colorScheme))
            .frame(width: colW)
            .padding(.vertical, 4)
    }

    var body: some View {
        let ouTotal = (odd.overPoints ?? odd.underPoints).map(OddsFormatting.formatPoints) ?? ""
        let awayOUWon = awayIsFav ? odd.underWon : odd.overWon
        let homeOUWon = awayIsFav ? odd.overWon : odd.underWon
        let sprAwayLost = odd.sprAwayWon == false
        let sprHomeLost = odd.sprHomeWon == false
        let scores = scores

        HStack(alignment: .center, spacing: 10) {
            NavigationLink {
                ViewGameDetail(
                    gameId: odd.gameId,
                    home: odd.homeAbbr,
                    away: odd.awayAbbr,
                    homeTeamId: odd.homeTeamId,
                    awayTeamId: odd.awayTeamId,
                    leagueId: odd.leagueId
                )
            } label: {
                Image(systemName: odd.sportIcon)
                    .font(.title)
                    .foregroundStyle(theme.primaryText(colorScheme))
                    .frame(width: 34)
            }
            .buttonStyle(.plain)

            VStack(alignment: .leading, spacing: 6) {
                // Header row: time | spacer | score placeholder (if game complete) | ML | SPR | O/U
                HStack(spacing: 4) {
                    if let time = formattedTime {
                        Text(time)
                            .font(.caption)
                            .foregroundStyle(.secondary)
                    }
                    Spacer()
                    if scores != nil { Spacer().frame(width: scoreW) }
                    ForEach(["ML", "SPR", "O/U"], id: \.self) { h in
                        Text(h)
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.secondary)
                            .frame(width: colW, alignment: .center)
                    }
                }

                // Away row
                HStack(spacing: 4) {
                    teamAbbrCapsule(odd.awayAbbr, teamId: odd.awayTeamId)
                        .frame(maxWidth: .infinity, alignment: .leading)
                    if let s = scores { scoreText(s.away) }
                    priceCapsule(odd.mlAwayPrice, subtitle: OddsFormatting.impliedPct(odd.mlAwayPrice),
                                 betHash: odd.mlAwayBetHash, won: odd.mlAwayWon) {
                        guard let p = odd.mlAwayPrice, let h = odd.mlAwayBetHash else { return }
                        onBetSelected(SelectedBet(betHash: h, type: "ML", side: "Away", price: p, points: nil,
                                                  awayAbbr: odd.awayAbbr, homeAbbr: odd.homeAbbr,
                                                  gameTime: odd.gameTime, gameDate: odd.gameDt,
                                                  homeTeamId: odd.homeTeamId, awayTeamId: odd.awayTeamId, leagueId: odd.leagueId))
                    }
                    if sprAwayLost, let marginText = odd.margin.map(OddsFormatting.formatPoints) {
                        completedValueText(marginText)
                    } else {
                        priceCapsule(odd.sprAwayPrice,
                                     subtitle: odd.sprAwayPoints.map(OddsFormatting.formatPointsSigned) ?? "",
                                     betHash: odd.sprAwayBetHash, won: odd.sprAwayWon) {
                            guard let p = odd.sprAwayPrice, let h = odd.sprAwayBetHash else { return }
                            onBetSelected(SelectedBet(betHash: h, type: "SPR", side: "Away", price: p, points: odd.sprAwayPoints,
                                                      awayAbbr: odd.awayAbbr, homeAbbr: odd.homeAbbr,
                                                      gameTime: odd.gameTime, gameDate: odd.gameDt,
                                                      homeTeamId: odd.homeTeamId, awayTeamId: odd.awayTeamId, leagueId: odd.leagueId))
                        }
                    }
                    if awayOUWon == false, let totalText = odd.total.map(OddsFormatting.formatPoints) {
                        completedValueText(totalText)
                    } else {
                        priceCapsule(
                            awayIsFav ? odd.underPrice : odd.overPrice,
                            subtitle: awayIsFav ? "U \(ouTotal)" : "O \(ouTotal)",
                            betHash: awayIsFav ? odd.underBetHash : odd.overBetHash,
                            won: awayOUWon
                        ) {
                            let price = awayIsFav ? odd.underPrice : odd.overPrice
                            let hash  = awayIsFav ? odd.underBetHash : odd.overBetHash
                            let pts   = odd.overPoints ?? odd.underPoints
                            guard let p = price, let h = hash else { return }
                            onBetSelected(SelectedBet(betHash: h, type: "O/U", side: awayIsFav ? "Under" : "Over",
                                                      price: p, points: pts, awayAbbr: odd.awayAbbr,
                                                      homeAbbr: odd.homeAbbr, gameTime: odd.gameTime, gameDate: odd.gameDt,
                                                      homeTeamId: odd.homeTeamId, awayTeamId: odd.awayTeamId, leagueId: odd.leagueId))
                        }
                    }
                }

                // Home row
                HStack(spacing: 4) {
                    teamAbbrCapsule(odd.homeAbbr, teamId: odd.homeTeamId)
                        .frame(maxWidth: .infinity, alignment: .leading)
                    if let s = scores { scoreText(s.home) }
                    priceCapsule(odd.mlHomePrice, subtitle: OddsFormatting.impliedPct(odd.mlHomePrice),
                                 betHash: odd.mlHomeBetHash, won: odd.mlHomeWon) {
                        guard let p = odd.mlHomePrice, let h = odd.mlHomeBetHash else { return }
                        onBetSelected(SelectedBet(betHash: h, type: "ML", side: "Home", price: p, points: nil,
                                                  awayAbbr: odd.awayAbbr, homeAbbr: odd.homeAbbr,
                                                  gameTime: odd.gameTime, gameDate: odd.gameDt,
                                                  homeTeamId: odd.homeTeamId, awayTeamId: odd.awayTeamId, leagueId: odd.leagueId))
                    }
                    if sprHomeLost, let marginText = odd.margin.map(OddsFormatting.formatPoints) {
                        completedValueText(marginText)
                    } else {
                        priceCapsule(odd.sprHomePrice,
                                     subtitle: odd.sprHomePoints.map(OddsFormatting.formatPointsSigned) ?? "",
                                     betHash: odd.sprHomeBetHash, won: odd.sprHomeWon) {
                            guard let p = odd.sprHomePrice, let h = odd.sprHomeBetHash else { return }
                            onBetSelected(SelectedBet(betHash: h, type: "SPR", side: "Home", price: p, points: odd.sprHomePoints,
                                                      awayAbbr: odd.awayAbbr, homeAbbr: odd.homeAbbr,
                                                      gameTime: odd.gameTime, gameDate: odd.gameDt,
                                                      homeTeamId: odd.homeTeamId, awayTeamId: odd.awayTeamId, leagueId: odd.leagueId))
                        }
                    }
                    if homeOUWon == false, let totalText = odd.total.map(OddsFormatting.formatPoints) {
                        completedValueText(totalText)
                    } else {
                        priceCapsule(
                            awayIsFav ? odd.overPrice : odd.underPrice,
                            subtitle: awayIsFav ? "O \(ouTotal)" : "U \(ouTotal)",
                            betHash: awayIsFav ? odd.overBetHash : odd.underBetHash,
                            won: homeOUWon
                        ) {
                            let price = awayIsFav ? odd.overPrice : odd.underPrice
                            let hash  = awayIsFav ? odd.overBetHash : odd.underBetHash
                            let pts   = odd.overPoints ?? odd.underPoints
                            guard let p = price, let h = hash else { return }
                            onBetSelected(SelectedBet(betHash: h, type: "O/U", side: awayIsFav ? "Over" : "Under",
                                                      price: p, points: pts, awayAbbr: odd.awayAbbr,
                                                      homeAbbr: odd.homeAbbr, gameTime: odd.gameTime, gameDate: odd.gameDt,
                                                      homeTeamId: odd.homeTeamId, awayTeamId: odd.awayTeamId, leagueId: odd.leagueId))
                        }
                    }
                }
            }
        }
        .padding()
        .background(theme.cardBackground(colorScheme))
        .clipShape(RoundedRectangle(cornerRadius: 14))
    }
}

#if DEBUG
#Preview("GameOddsCard – upcoming") {
    CardGameOdds(odd: Mock.odds) { _ in }
        .padding()
        .environmentObject(AppTheme())
}

#Preview("GameOddsCard – completed") {
    CardGameOdds(odd: Mock.oddsCompleted) { _ in }
        .padding()
        .environmentObject(AppTheme())
}

#Preview("GameOddsCard – enhanced teams") {
    CardGameOdds(
        odd: Mock.odds,
        teamLevels: [Mock.odds.awayTeamId: 2, Mock.odds.homeTeamId: 1],
        showJuiceCapsule: true
    ) { _ in }
        .padding()
        .environmentObject(AppTheme())
}
#endif
