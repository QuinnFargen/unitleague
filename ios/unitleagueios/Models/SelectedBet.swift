import Foundation

struct SelectedBet: Identifiable {
    let id = UUID()
    let betHash: String
    let type: String        // "ML", "SPR", "O/U", or "" when unknown
    let side: String        // kept for PlacedBet compat; "" when unused
    let price: Double
    let points: Double?     // spread value or O/U total; nil for ML
    let awayAbbr: String
    let homeAbbr: String
    let gameTime: String?
    let gameDate: String?
    var team: String? = nil  // team abbr from Txn (e.g. "BAL"); preferred over side-logic
    var unit: Double? = nil  // when set, CardBet shows unit count after price
    var homeTeamId: Int? = nil
    var awayTeamId: Int? = nil
    var leagueId: Int? = nil
    var unitEnhanced: Double? = nil
    var priceEnhanced: Double? = nil
    var homeScore: Int? = nil
    var awayScore: Int? = nil
}

extension SelectedBet {
    init(placedBet: PlacedBet) {
        self.init(
            betHash:  placedBet.betHash,
            type:     placedBet.type,
            side:     placedBet.side,
            price:    placedBet.price,
            points:   placedBet.points,
            awayAbbr: placedBet.awayAbbr,
            homeAbbr: placedBet.homeAbbr,
            gameTime: placedBet.gameTime,
            gameDate: placedBet.gameDate,
            homeTeamId: placedBet.homeTeamId,
            awayTeamId: placedBet.awayTeamId,
            leagueId: placedBet.leagueId
        )
    }
}

// MARK: - BetGuard

/// Client-side bet guardrails; the API enforces the same rules in routers/txn.py.
enum BetGuard {
    static let cutoff: TimeInterval = 5 * 60

    private static let isoFormatter: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withColonSeparatorInTimeZone]
        return f
    }()

    /// True once we're within 5 minutes of tip-off (or past it).
    static func gameStarted(_ gameTime: String?, now: Date = .now) -> Bool {
        guard let gameTime, let start = isoFormatter.date(from: gameTime) else { return false }
        return now >= start.addingTimeInterval(-cutoff)
    }

    /// A league-bound syndicate only takes bets from its league; an unbound one takes all.
    static func leagueAllowed(_ leagueId: Int?, syndicate: Syndicate?) -> Bool {
        guard let required = syndicate?.leagueId else { return true }
        return leagueId == required
    }

    /// Why a set of legs can't be submitted, or nil when they can.
    static func blockReason(legs: [(gameTime: String?, leagueId: Int?)], syndicateId: Int, syndicate: Syndicate?, now: Date = .now) -> String? {
        #if DEBUG
        _ = _betGuardSelfCheck
        #endif
        if syndicateId == 0 { return "Pick a Syndicate" }
        if legs.contains(where: { gameStarted($0.gameTime, now: now) }) { return "Game has Started" }
        if legs.contains(where: { !leagueAllowed($0.leagueId, syndicate: syndicate) }) { return "Wrong League for Syndicate" }
        return nil
    }
}

#if DEBUG
private let _betGuardSelfCheck: Void = {
    let start = "2026-01-01T20:00:00Z"
    let t = ISO8601DateFormatter().date(from: start)!
    assert(!BetGuard.gameStarted(start, now: t.addingTimeInterval(-301)))
    assert(BetGuard.gameStarted(start, now: t.addingTimeInterval(-300)))
    let nba = Syndicate(syndicateId: 1, name: "x", leagueId: 1)
    assert(BetGuard.leagueAllowed(2, syndicate: nil))
    assert(!BetGuard.leagueAllowed(2, syndicate: nba))
    assert(!BetGuard.leagueAllowed(nil, syndicate: nba))
}()
#endif
