import Foundation

struct Bettor: Codable {
    let bettorId: Int
    /// Nil for Google bettors; Apple and Google sign-ins are separate bettors.
    let appleSub: String?
    let appleEmail: String?
    let appleName: String?
    let googleName: String?
    /// Editable email; starts as the Apple or Google one.
    let email: String?
    let profileName: String?
    let symbol: String?
    let color: String?
    let favoriteTeamId: Int?
    /// API session token; only present on sign-in responses.
    let sessionToken: String?

    enum CodingKeys: String, CodingKey {
        case bettorId = "bettor_id"
        case appleSub = "apple_sub"
        case appleEmail = "apple_email"
        case appleName = "apple_name"
        case googleName = "google_name"
        case email
        case profileName = "profile_name"
        case symbol
        case color
        case favoriteTeamId = "favorite_team_id"
        case sessionToken = "session_token"
    }
}

struct BettorStats: Codable, Identifiable {
    var id: Int { bettorId }
    let bettorId: Int
    let profileName: String?
    let symbol: String?
    let color: String?
    let favoriteTeamId: Int?
    let favoriteTeamAbbr: String?
    let favoriteLeagueId: Int?
    let careerBalance: Double

    enum CodingKeys: String, CodingKey {
        case bettorId = "bettor_id"
        case profileName = "profile_name"
        case symbol
        case color
        case favoriteTeamId = "favorite_team_id"
        case favoriteTeamAbbr = "favorite_team_abbr"
        case favoriteLeagueId = "favorite_league_id"
        case careerBalance = "career_balance"
    }
}

struct BettorLeagueBalance: Codable, Identifiable {
    var id: Int { leagueId }
    let bettorId: Int
    let leagueId: Int
    let balance: Double

    enum CodingKeys: String, CodingKey {
        case bettorId = "bettor_id"
        case leagueId = "league_id"
        case balance
    }
}
