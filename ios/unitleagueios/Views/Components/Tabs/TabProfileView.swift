import SwiftUI
import AuthenticationServices

struct TabProfileView: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    @AppStorage("appleUserName")       private var appleUserName: String   = ""
    @AppStorage("customUserName")      private var customUserName: String  = ""
    @AppStorage("profileSymbol")       private var profileSymbol: String   = ProfileOption.symbols[0]
    @AppStorage("profileSaved")        private var profileSaved: Bool      = false
    @AppStorage("bettorId")            private var bettorId: Int           = 0
    @AppStorage("selectedSyndicateId") private var syndicateId: Int        = 0
    @AppStorage("appleSub")            private var appleSub: String        = ""
    @AppStorage("appleEmail")          private var appleEmail: String      = ""  // Apple's, resent on sign-in
    @AppStorage("email")               private var email: String           = ""  // the bettor's editable one
    @State private var authError: String?
    @State private var showingEditProfile = false
    @State private var stats: BettorStats?

    private var displayName: String {
        customUserName.isEmpty ? appleUserName : customUserName
    }

    var body: some View {
        NavigationStack {
            ZStack {
                theme.appBackground(colorScheme).ignoresSafeArea()

                if appleUserName.isEmpty {
                    signInView
                } else {
                    savedProfileView
                }
            }
            .tabToolbar()
            .sheet(isPresented: $showingEditProfile) {
                SheetEditProfile()
            }
            .onAppear {
                if !appleUserName.isEmpty && !profileSaved {
                    showingEditProfile = true
                }
            }
            .task(id: bettorId) {
                await loadProfileData()
            }
        }
    }

    private func loadProfileData() async {
        guard bettorId != 0 else { return }
        stats = try? await BettorService().fetchStats(bettorId: bettorId)
    }

    private var signInView: some View {
        VStack(spacing: 40) {
            Text("Unit League")
                .font(.system(size: 48, weight: .bold, design: .rounded))
                .foregroundStyle(theme.primaryText(colorScheme))

            SignInWithAppleButton(.signIn) { request in
                request.requestedScopes = [.fullName, .email]
            } onCompletion: { result in
                switch result {
                case .success(let auth):
                    guard let credential = auth.credential as? ASAuthorizationAppleIDCredential else { return }
                    guard let tokenData = credential.identityToken,
                          let identityToken = String(data: tokenData, encoding: .utf8) else {
                        authError = "Sign in failed: Apple didn't return an identity token."
                        return
                    }
                    // Apple only returns fullName and email on the very first authorization.
                    // Persist them so subsequent sign-ins still have the values.
                    let first = credential.fullName?.givenName ?? ""
                    let last = credential.fullName?.familyName ?? ""
                    let name = [first, last].filter { !$0.isEmpty }.joined(separator: " ")
                    if let email = credential.email { appleEmail = email }
                    let storedEmail = appleEmail.isEmpty ? nil : appleEmail
                    authError = nil

                    Task {
                        do {
                            let bettor = try await BettorService().createBettor(
                                identityToken: identityToken,
                                appleEmail: storedEmail,
                                appleName: name.isEmpty ? nil : name
                            )
                            appleSub = credential.user
                            // Apple only sends the name on the first authorization; after that use the one the API kept.
                            applySignIn(bettor, name: [name, bettor.appleName ?? ""].first { !$0.isEmpty } ?? "Player")
                        } catch {
                            authError = "Account setup failed: \(error.localizedDescription)"
                        }
                    }
                case .failure(let error):
                    let asError = error as? ASAuthorizationError
                    if asError?.code != .canceled {
                        authError = "Sign in failed. Make sure you're signed into an Apple ID in Settings."
                    }
                }
            }
            .signInWithAppleButtonStyle(.white)
            .frame(height: 50)
            .frame(maxWidth: 280)
            .cornerRadius(8)

            if GoogleSignIn.clientID != nil {
                Button {
                    Task { await signInWithGoogle() }
                } label: {
                    Label {
                        Text("Sign in with Google")
                    } icon: {
                        Image("GoogleLogo").resizable().frame(width: 18, height: 18)
                    }
                        .font(.system(size: 19, weight: .medium))
                        .foregroundStyle(.black)
                        .frame(maxWidth: 280, minHeight: 50)
                        .background(.white)
                        .cornerRadius(8)
                }
                .padding(.top, -28)  // sit close under the Apple button inside the spaced VStack
            }

            if let msg = authError {
                Text(msg)
                    .font(.footnote)
                    .foregroundStyle(theme.error)
                    .multilineTextAlignment(.center)
                    .padding(.horizontal)
            }

            Button("Sign in as Test User") {
                appleUserName = "Test User"
            }
            .font(.caption)
            .foregroundStyle(.secondary)
        }
    }

    /// Google sign-ins are separate bettors from Apple ones (appleSub stays empty).
    private func signInWithGoogle() async {
        authError = nil
        do {
            let idToken = try await GoogleSignIn().idToken()
            let bettor = try await BettorService().createGoogleBettor(idToken: idToken)
            appleSub = ""  // so account deletion never asks Apple to re-authorize a Google bettor
            applySignIn(bettor, name: bettor.googleName ?? "Player")
        } catch let error as ASWebAuthenticationSessionError where error.code == .canceledLogin {
            return
        } catch {
            authError = "Google sign in failed: \(error.localizedDescription)"
        }
    }

    private func applySignIn(_ bettor: Bettor, name: String) {
        bettorId = bettor.bettorId
        if let pn = bettor.profileName, !pn.isEmpty { customUserName = pn }
        if let sym = bettor.symbol, !sym.isEmpty    { profileSymbol = sym }
        if let col = bettor.color,
           let accent = AccentOption(rawValue: col)  { theme.accentOption = accent }
        if !customUserName.isEmpty                   { profileSaved = true }
        email = bettor.email ?? ""
        // Set last: a non-empty name switches this tab to the signed-in profile, so it
        // only happens once the API has issued a session.
        appleUserName = name
    }

    private var savedProfileView: some View {
        ScrollView {
            VStack(spacing: 24) {
                CardProfile(
                    symbol: profileSymbol,
                    color: theme.accentOption.rawValue,
                    name: displayName,
                    favoriteTeamAbbr: stats?.favoriteTeamAbbr,
                    favoriteLeagueId: stats?.favoriteLeagueId,
                    careerUnits: stats?.careerBalance,
                    isEditable: true,
                    onEdit: { showingEditProfile = true }
                )

                NavigationLink {
                    ViewPerformance()
                } label: {
                    NavCardRow(icon: "chart.line.uptrend.xyaxis", title: "Pick Performance")
                }
                .buttonStyle(.plain)

                VStack(alignment: .leading, spacing: 10) {
                    Text("Learn")
                        .font(.title3.weight(.bold))
                        .foregroundStyle(theme.primaryText(colorScheme))

                    ForEach(LearnSection.allCases) { section in
                        NavigationLink {
                            section.destination
                        } label: {
                            NavCardRow(icon: section.icon, title: section.label)
                        }
                        .buttonStyle(.plain)
                    }
                }
            }
            .padding(.horizontal, 16)
            .padding(.top, 16)
            .padding(.bottom, 32)
        }
    }
}


enum ProfileOption {
    static let symbols = [
        "figure.american.football.circle.fill",
        "figure.basketball.circle.fill",
        "figure.baseball.circle.fill",
        "figure.hockey.circle.fill",
        "figure.pickleball.circle.fill",
        "figure.equestrian.sports.circle.fill",
        "figure.fencing.circle.fill",
        "figure.fishing.circle.fill",
        "figure.roll.runningpace.circle.fill",
        "figure.hand.cycling.circle.fill",
        "figure.strengthtraining.traditional.circle.fill",
        "trash.circle.fill",
        "graduationcap.circle.fill",
        "power.circle.fill",
        "tornado.circle.fill",
        "creditcard.circle.fill",
        "briefcase.circle.fill",
        "airplane.circle.fill",
        "tsa.circle.fill",
        "fuelpump.circle.fill",
        "hare.circle.fill",
        "tortoise.circle.fill",
        "fork.knife.circle.fill",
        "battery.100percent.circle.fill"
    ]

    static let colorNames = ["green", "blue", "orange", "purple", "red"]

    static func color(for name: String) -> Color {
        if let accent = AccentOption(rawValue: name) { return accent.color }
        switch name {
        case "green":  return .green
        case "blue":   return .blue
        case "orange": return .orange
        case "purple": return .purple
        case "red":    return .red
        default:       return .green
        }
    }
}

#Preview {
    TabProfileView()
        .environmentObject(AppTheme())
        .environmentObject(BetStore())
}
