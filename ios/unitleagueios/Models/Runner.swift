import Foundation

struct Runner: Codable, Identifiable {
    var id: Int { runnerId }
    let runnerId: Int
    let bettorId: Int
    let syndicateId: Int
    let role: String
    let active: Bool?
    let balance: Double?
    let profileName: String?
    let symbol: String?
    let color: String?
    /// "free" or "pro"; only on `/mart/runner` responses.
    var membership: String? = nil
    /// Syndicates left to start before someone has to pay; pro never spends these.
    var prepaidSyndicates: Int? = nil

    var isPro: Bool { membership == "pro" }
    /// Same rule as the API's `needs_payment`.
    var needsPayment: Bool { !isPro && (prepaidSyndicates ?? 0) < 1 }

    enum CodingKeys: String, CodingKey {
        case runnerId = "runner_id"
        case bettorId = "bettor_id"
        case syndicateId = "syndicate_id"
        case role
        case active
        case balance
        case profileName = "profile_name"
        case symbol
        case color
        case membership
        case prepaidSyndicates = "prepaid_syndicates"
    }
}
