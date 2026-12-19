import AuthenticationServices
import CryptoKit
import UIKit

/// Sign in with Google without Google's SDK: the OAuth code flow with PKCE in the system's web
/// auth sheet, then the code is swapped for an ID token at Google's token endpoint. iOS OAuth
/// clients have no client secret, so nothing secret ships in the app.
@MainActor
final class GoogleSignIn: NSObject, ASWebAuthenticationPresentationContextProviding {
    enum Failure: LocalizedError {
        case notConfigured, failed
        var errorDescription: String? {
            switch self {
            case .notConfigured: return "Google sign-in isn't set up in this build."
            case .failed: return "Google didn't return a sign-in token."
            }
        }
    }

    /// The iOS OAuth client id from Info.plist `GoogleClientID` (…apps.googleusercontent.com).
    static var clientID: String? {
        (Bundle.main.object(forInfoDictionaryKey: "GoogleClientID") as? String).flatMap { $0.isEmpty ? nil : $0 }
    }

    private var session: ASWebAuthenticationSession?  // must stay alive while the sheet is up

    /// Shows Google's sign-in sheet and returns the Google ID token for the API.
    /// Throws ASWebAuthenticationSessionError.canceledLogin when the user closes the sheet.
    func idToken() async throws -> String {
        guard let clientID = Self.clientID else { throw Failure.notConfigured }
        // Google's redirect for iOS clients: the client id reversed, used as a URL scheme.
        let scheme = clientID.split(separator: ".").reversed().joined(separator: ".")
        let redirectURI = "\(scheme):/oauthredirect"
        let verifier = Self.randomString()
        let state = Self.randomString()
        let challenge = Data(SHA256.hash(data: Data(verifier.utf8))).base64URLEncoded

        var auth = URLComponents(string: "https://accounts.google.com/o/oauth2/v2/auth")!
        auth.queryItems = [
            .init(name: "client_id", value: clientID),
            .init(name: "redirect_uri", value: redirectURI),
            .init(name: "response_type", value: "code"),
            .init(name: "scope", value: "openid email profile"),
            .init(name: "code_challenge", value: challenge),
            .init(name: "code_challenge_method", value: "S256"),
            .init(name: "state", value: state),
            .init(name: "prompt", value: "select_account"),
        ]

        let callback: URL = try await withCheckedThrowingContinuation { continuation in
            let session = ASWebAuthenticationSession(url: auth.url!, callback: .customScheme(scheme)) { url, error in
                if let url { continuation.resume(returning: url) } else { continuation.resume(throwing: error ?? Failure.failed) }
            }
            session.presentationContextProvider = self
            self.session = session
            session.start()
        }
        session = nil

        let items = URLComponents(url: callback, resolvingAgainstBaseURL: false)?.queryItems ?? []
        guard items.first(where: { $0.name == "state" })?.value == state,
              let code = items.first(where: { $0.name == "code" })?.value else { throw Failure.failed }

        var request = URLRequest(url: URL(string: "https://oauth2.googleapis.com/token")!)
        request.httpMethod = "POST"
        request.setValue("application/x-www-form-urlencoded", forHTTPHeaderField: "Content-Type")
        request.httpBody = Self.form([
            "code": code,
            "client_id": clientID,
            "redirect_uri": redirectURI,
            "code_verifier": verifier,
            "grant_type": "authorization_code",
        ])
        let (data, _) = try await URLSession.shared.data(for: request)
        struct Tokens: Decodable { let id_token: String? }
        guard let idToken = try? JSONDecoder().decode(Tokens.self, from: data).id_token else { throw Failure.failed }
        return idToken
    }

    nonisolated func presentationAnchor(for session: ASWebAuthenticationSession) -> ASPresentationAnchor {
        MainActor.assumeIsolated {
            UIApplication.shared.connectedScenes
                .compactMap { $0 as? UIWindowScene }
                .flatMap(\.windows)
                .first { $0.isKeyWindow } ?? ASPresentationAnchor()
        }
    }

    private static func randomString() -> String {
        var bytes = [UInt8](repeating: 0, count: 32)
        _ = SecRandomCopyBytes(kSecRandomDefault, bytes.count, &bytes)
        return Data(bytes).base64URLEncoded
    }

    private static func form(_ fields: [String: String]) -> Data {
        let allowed = CharacterSet.alphanumerics.union(CharacterSet(charactersIn: "-._~"))
        return fields
            .map { "\($0.key)=\($0.value.addingPercentEncoding(withAllowedCharacters: allowed) ?? "")" }
            .joined(separator: "&")
            .data(using: .utf8)!
    }
}

private extension Data {
    var base64URLEncoded: String {
        base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
    }
}
