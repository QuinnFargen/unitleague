//
//  EditProfileSheet.swift
//  unitleagueios
//
//  Created by Quinn Fargen on 5/23/26.
//
//  Used in TabProfileView. Also reused (via the `runner` init param) by
//  ViewSyndicate to edit a Runner's name/symbol/color within a syndicate.


import SwiftUI
import AuthenticationServices

struct SheetEditProfile: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.dismiss) private var dismiss
    @EnvironmentObject private var betStore: BetStore
    @AppStorage("appleUserName")  private var appleUserName: String  = ""
    @AppStorage("customUserName") private var customUserName: String = ""
    @AppStorage("profileSymbol")  private var profileSymbol: String  = ProfileOption.symbols[0]
    @AppStorage("profileSaved")   private var profileSaved: Bool     = false
    @AppStorage("bettorId")       private var bettorId: Int          = 0
    @AppStorage("appleSub")       private var appleSub: String       = ""
    @AppStorage("email")          private var bettorEmail: String    = ""
    @AppStorage("appleEmail")     private var appleEmail: String     = ""
    @AppStorage("notificationsEnabled") private var notificationsEnabled: Bool = true

    /// When set, the sheet edits this syndicate Runner's name/symbol/color instead of the
    /// signed-in bettor's own profile (email + notifications are hidden in this mode).
    var runner: Binding<Runner>?

    @State private var isEditingUsername = false
    @State private var usernameInput = ""
    @State private var isEditingEmail = false
    @State private var emailInput = ""
    @State private var showingSymbolPicker = false
    @State private var isSaving = false
    @State private var showingDeleteConfirm = false
    @State private var isDeleting = false
    @State private var errorMessage: String?
    @State private var favoriteTeamId: Int?
    @State private var favoriteTeamAbbr: String?
    @State private var showingTeamPicker = false
    @State private var didLoadStats = false

    @State private var runnerName: String
    @State private var runnerSymbol: String
    @State private var runnerColor: AccentOption

    private var isRunnerMode: Bool { runner != nil }

    private var displayName: String {
        customUserName.isEmpty ? appleUserName : customUserName
    }

    private var symbolBinding: Binding<String> {
        isRunnerMode ? $runnerSymbol : $profileSymbol
    }

    private var displayColor: Color {
        isRunnerMode ? runnerColor.color : theme.accent
    }

    private var colorBinding: Binding<AccentOption> {
        if isRunnerMode {
            return $runnerColor
        }
        return Binding(get: { theme.accentOption }, set: { theme.accentOption = $0 })
    }

    /// Green/red are reserved for win/loss indicators, so they're excluded from the
    /// signed-in bettor's own profile color — runner colors aren't restricted.
    private var blockedColors: Set<AccentOption> {
        isRunnerMode ? [] : AccentOption.blockedForProfile
    }

    init(runner: Binding<Runner>? = nil) {
        self.runner = runner
        _runnerName = State(initialValue: runner?.wrappedValue.profileName ?? "")
        _runnerSymbol = State(initialValue: runner?.wrappedValue.symbol ?? ProfileOption.symbols[0])
        _runnerColor = State(initialValue: AccentOption(rawValue: runner?.wrappedValue.color ?? "") ?? .green)
    }

    var body: some View {
        NavigationStack {
            ZStack {
                theme.appBackground(colorScheme).ignoresSafeArea()

                ScrollView {
                    VStack(spacing: 32) {
                        symbolHeader

                        nameSection

                        if !isRunnerMode {
                            emailSection
                        }

                        if !isRunnerMode {
                            favoriteTeamSection
                        }

                        if !isRunnerMode {
                            notificationsSection
                        }

                        if let error = errorMessage {
                            Text(error)
                                .font(.caption)
                                .foregroundStyle(theme.error)
                                .multilineTextAlignment(.center)
                                .padding(.horizontal, 32)
                        }

                        VStack(spacing: 12) {
                            Button {
                                save()
                            } label: {
                                HStack(spacing: 8) {
                                    if isSaving { ProgressView().scaleEffect(0.8) }
                                    Text(isRunnerMode ? "Save Runner" : "Save Profile")
                                        .font(.body).fontWeight(.medium)
                                }
                                .foregroundStyle(theme.accent)
                                .frame(maxWidth: .infinity)
                                .padding(.vertical, 14)
                                .background(theme.accent.opacity(0.12))
                                .clipShape(RoundedRectangle(cornerRadius: 12))
                            }
                            .disabled(isSaving || (isRunnerMode && runnerName.trimmingCharacters(in: .whitespaces).isEmpty))

                            if !isRunnerMode {
                                Button {
                                    appleUserName = ""
                                    customUserName = ""
                                    bettorEmail = ""
                                    appleEmail = ""
                                    appleSub = ""
                                    bettorId = 0
                                    profileSaved = false
                                    dismiss()
                                } label: {
                                    Text("Sign Out")
                                        .font(.body)
                                        .fontWeight(.medium)
                                        .foregroundStyle(theme.error)
                                        .frame(maxWidth: .infinity)
                                        .padding(.vertical, 14)
                                        .background(theme.error.opacity(0.12))
                                        .clipShape(RoundedRectangle(cornerRadius: 12))
                                }

                                Button(role: .destructive) {
                                    showingDeleteConfirm = true
                                } label: {
                                    HStack(spacing: 8) {
                                        if isDeleting { ProgressView().scaleEffect(0.8) }
                                        Text("Delete Account")
                                            .font(.footnote)
                                            .fontWeight(.medium)
                                    }
                                    .foregroundStyle(theme.error)
                                    .frame(maxWidth: .infinity)
                                    .padding(.vertical, 10)
                                }
                                .disabled(isDeleting)
                                .confirmationDialog(
                                    "Delete your account?",
                                    isPresented: $showingDeleteConfirm,
                                    titleVisibility: .visible
                                ) {
                                    Button("Delete Account", role: .destructive) {
                                        Task { await deleteAccount() }
                                    }
                                    Button("Cancel", role: .cancel) {}
                                } message: {
                                    Text("This permanently deletes your profile, units, picks, and edges, and removes you from every syndicate. Syndicates you run are handed to another member. This can't be undone.")
                                }
                            }
                        }
                        .padding(.horizontal, 32)
                        .padding(.top, 8)
                        .padding(.bottom, 40)
                    }
                }
            }
            .navigationTitle(isRunnerMode ? "Edit Runner" : "Edit Profile")
            .navigationBarTitleDisplayMode(.inline)
            .keyboardDismissButton()
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") {
                        if isRunnerMode || profileSaved { dismiss() }
                    }
                    .disabled(!isRunnerMode && !profileSaved)
                }
            }
            .sheet(isPresented: $showingSymbolPicker) {
                SheetSymbolPicker(
                    selectedSymbol: symbolBinding,
                    symbols: ProfileOption.symbols,
                    selectedColor: colorBinding,
                    blockedColors: blockedColors,
                    title: isRunnerMode ? "Runner Symbol" : "Profile Symbol"
                )
            }
            .task {
                // .task re-runs every time this view reappears, including when popping back from
                // the team picker; load once so a server fetch doesn't overwrite an unsaved pick.
                guard !isRunnerMode, bettorId != 0, !didLoadStats else { return }
                didLoadStats = true
                if let stats = try? await BettorService().fetchStats(bettorId: bettorId) {
                    favoriteTeamId = stats.favoriteTeamId
                    favoriteTeamAbbr = stats.favoriteTeamAbbr
                }
            }
        }
    }

    private func deleteAccount() async {
        isDeleting = true
        errorMessage = nil
        defer { isDeleting = false }

        if bettorId != 0 {
            do {
                // Apple-linked accounts re-authenticate so the API can revoke the Apple token.
                let code = appleSub.isEmpty ? nil : try await AppleReauthorizer().authorizationCode()
                try await BettorService().deleteBettor(bettorId: bettorId, authorizationCode: code)
            } catch let error as ASAuthorizationError where error.code == .canceled {
                return
            } catch {
                errorMessage = "Couldn't delete account: \(error.localizedDescription)"
                return
            }
        }

        LocalAccountData.wipe()
        SessionToken.clear()
        betStore.clearBookmarks()
        theme.accentOption = AccentOption.defaultProfileColor
        appleUserName = ""
        customUserName = ""
        bettorEmail = ""
        appleEmail = ""
        appleSub = ""
        bettorId = 0
        profileSaved = false
        dismiss()
    }

    private var symbolHeader: some View {
        Button {
            showingSymbolPicker = true
        } label: {
            ZStack(alignment: .bottomTrailing) {
                Image(systemName: symbolBinding.wrappedValue)
                    .font(.system(size: 72))
                    .foregroundStyle(displayColor)
                    .frame(width: 108, height: 108)

                Image(systemName: "pencil.circle.fill")
                    .font(.title2)
                    .foregroundStyle(displayColor)
                    .background(Circle().fill(theme.appBackground(colorScheme)))
                    .clipShape(Circle())
            }
        }
        .buttonStyle(.plain)
        .padding(.top, 32)
    }

    @ViewBuilder
    private var nameSection: some View {
        if isEditingUsername {
            HStack(spacing: 12) {
                TextField(isRunnerMode ? "Runner name" : "Username", text: $usernameInput)
                    .font(.title2)
                    .fontWeight(.semibold)
                    .foregroundStyle(theme.primaryText(colorScheme))
                    .multilineTextAlignment(.center)
                    .autocorrectionDisabled()
                    .textInputAutocapitalization(.never)

                Button("Save") {
                    let trimmed = usernameInput.trimmingCharacters(in: .whitespaces)
                    if !trimmed.isEmpty {
                        if isRunnerMode { runnerName = trimmed } else { customUserName = trimmed }
                    }
                    isEditingUsername = false
                }
                .tint(theme.accent)
            }
            .padding(.horizontal, 40)
        } else {
            Button {
                usernameInput = isRunnerMode ? runnerName : displayName
                isEditingUsername = true
            } label: {
                HStack(spacing: 8) {
                    Text(isRunnerMode ? (runnerName.isEmpty ? "Runner Name" : runnerName) : displayName)
                        .font(.title)
                        .fontWeight(.semibold)
                        .foregroundStyle(theme.primaryText(colorScheme))
                    Image(systemName: "pencil")
                        .font(.body)
                        .foregroundStyle(.secondary)
                }
            }
            .buttonStyle(.plain)
        }
    }

    @ViewBuilder
    private var emailSection: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Email")
                .font(.caption)
                .foregroundStyle(.secondary)
                .padding(.horizontal, 32)

            if isEditingEmail {
                HStack(spacing: 12) {
                    TextField("Email", text: $emailInput)
                        .font(.body)
                        .foregroundStyle(theme.primaryText(colorScheme))
                        .keyboardType(.emailAddress)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()

                    Button("Save") {
                        let trimmed = emailInput.trimmingCharacters(in: .whitespaces)
                        if !trimmed.isEmpty { bettorEmail = trimmed }
                        isEditingEmail = false
                    }
                    .tint(theme.accent)
                }
                .padding(.horizontal, 32)
            } else {
                Button {
                    emailInput = bettorEmail
                    isEditingEmail = true
                } label: {
                    HStack(spacing: 8) {
                        Text(bettorEmail.isEmpty ? "Add email" : bettorEmail)
                            .font(.body)
                            .foregroundStyle(bettorEmail.isEmpty ? Color.secondary : theme.primaryText(colorScheme))
                        Image(systemName: "pencil")
                            .font(.caption)
                            .foregroundStyle(.secondary)
                    }
                    .padding(.horizontal, 32)
                }
                .buttonStyle(.plain)
            }
        }
    }

    @ViewBuilder
    private var favoriteTeamSection: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Favorite Team")
                .font(.caption)
                .foregroundStyle(.secondary)
                .padding(.horizontal, 32)

            Button {
                showingTeamPicker = true
            } label: {
                HStack(spacing: 8) {
                    Text(favoriteTeamAbbr ?? "Select a team")
                        .font(.body)
                        .foregroundStyle(favoriteTeamAbbr == nil ? Color.secondary : theme.primaryText(colorScheme))
                    Spacer()
                    Image(systemName: "chevron.right")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                .padding(.horizontal, 32)
            }
            .buttonStyle(.plain)
            .navigationDestination(isPresented: $showingTeamPicker) {
                FavoriteTeamPicker(onSelect: { team in
                    favoriteTeamId = team.id
                    favoriteTeamAbbr = team.abbr
                    showingTeamPicker = false  // pops the league list and team list together
                })
            }
        }
    }

    private var notificationsSection: some View {
        Toggle(isOn: $notificationsEnabled) {
            Text("Notifications")
                .foregroundStyle(theme.primaryText(colorScheme))
        }
        .tint(theme.accent)
        .padding(.horizontal, 32)
    }

    private func save() {
        if isEditingUsername {
            let trimmed = usernameInput.trimmingCharacters(in: .whitespaces)
            if !trimmed.isEmpty {
                if isRunnerMode { runnerName = trimmed } else { customUserName = trimmed }
            }
            isEditingUsername = false
        }
        if isEditingEmail, !isRunnerMode {
            let trimmed = emailInput.trimmingCharacters(in: .whitespaces)
            if !trimmed.isEmpty { bettorEmail = trimmed }
            isEditingEmail = false
        }

        if let runner {
            let runnerId = runner.wrappedValue.runnerId
            let name = runnerName.trimmingCharacters(in: .whitespaces)
            let symbol = runnerSymbol
            let color = runnerColor.rawValue
            guard !name.isEmpty else { return }
            isSaving = true
            errorMessage = nil
            Task {
                do {
                    let updated = try await RunnerService().updateRunner(
                        runnerId: runnerId,
                        profileName: name,
                        symbol: symbol,
                        color: color
                    )
                    runner.wrappedValue = updated
                    dismiss()
                } catch {
                    errorMessage = error.localizedDescription
                }
                isSaving = false
            }
        } else {
            let id = bettorId
            let name = customUserName.isEmpty ? appleUserName : customUserName
            let symbol = profileSymbol
            let color = theme.accentOption.rawValue
            let email = bettorEmail
            let teamId = favoriteTeamId
            // No bettor (e.g. the local test user): the profile only lives on this device.
            guard id != 0 else {
                profileSaved = true
                dismiss()
                return
            }
            isSaving = true
            errorMessage = nil
            Task {
                do {
                    try await BettorService().updateProfile(
                        bettorId: id,
                        profileName: name,
                        symbol: symbol,
                        color: color,
                        email: email.isEmpty ? nil : email,
                        favoriteTeamId: teamId
                    )
                    profileSaved = true
                    dismiss()
                } catch {
                    errorMessage = "Couldn't save profile: \(error.localizedDescription)"
                }
                isSaving = false
            }
        }
    }
}

// MARK: - FavoriteTeamPicker

/// League-then-team picker for `favoriteTeamSection` above, mirroring the league →
/// `ViewTeamList(onSelect:)` flow already used by the team-enhancement picker in
/// `SheetAddJuice`. Pushed onto `SheetEditProfile`'s own `NavigationStack`; the parent pops it
/// (and the team list above it) from `onSelect`. Calling `dismiss()` here instead, from two
/// levels down, dismissed the whole sheet.
private struct FavoriteTeamPicker: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme

    var onSelect: (Team) -> Void

    @State private var leagues: [League] = []
    @State private var isLoading = false

    var body: some View {
        ZStack {
            theme.appBackground(colorScheme).ignoresSafeArea()

            if isLoading {
                ProgressView()
            } else {
                ScrollView {
                    VStack(spacing: 10) {
                        ForEach(leagues) { league in
                            NavigationLink {
                                ViewTeamList(
                                    league: league,
                                    pickerTitle: "Favorite Team",
                                    onSelect: onSelect
                                )
                            } label: {
                                leagueRow(league)
                            }
                            .buttonStyle(.plain)
                        }
                    }
                    .padding(16)
                }
            }
        }
        .navigationTitle("Favorite Team")
        .navigationBarTitleDisplayMode(.inline)
        .task {
            isLoading = true
            leagues = (try? await LeagueService().fetchLeagues()) ?? []
            isLoading = false
        }
    }

    private func leagueRow(_ league: League) -> some View {
        HStack(spacing: 16) {
            Image(systemName: league.sportIcon)
                .font(.title2)
                .foregroundStyle(theme.primaryText(colorScheme))
                .frame(width: 44, height: 44)
                .background(theme.cardBackground(colorScheme))
                .clipShape(RoundedRectangle(cornerRadius: 10))

            Text(league.abbr)
                .font(.title3.weight(.semibold))
                .foregroundStyle(theme.primaryText(colorScheme))

            Spacer()

            Image(systemName: "chevron.right")
                .font(.caption)
                .foregroundStyle(.tertiary)
        }
        .padding()
        .background(theme.cardBackground(colorScheme))
        .clipShape(RoundedRectangle(cornerRadius: 14))
    }
}

#Preview("FavoriteTeamPicker") {
    Color.clear.sheet(isPresented: .constant(true)) {
        NavigationStack {
            FavoriteTeamPicker(onSelect: { _ in })
        }
        .environmentObject(AppTheme())
    }
}

#Preview("SheetEditProfile") {
    Color.clear.sheet(isPresented: .constant(true)) {
        SheetEditProfile()
            .environmentObject(AppTheme())
            .environmentObject(BetStore())
    }
}

#if DEBUG
#Preview("SheetEditProfile - Runner") {
    Color.clear.sheet(isPresented: .constant(true)) {
        SheetEditProfile(runner: .constant(Mock.runnerAdmin))
            .environmentObject(AppTheme())
            .environmentObject(BetStore())
    }
}
#endif
