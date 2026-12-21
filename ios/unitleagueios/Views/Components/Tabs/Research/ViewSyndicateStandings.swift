import SwiftUI

/// Every runner in a syndicate, ranked. Opened from `ViewSyndicate`, which only shows the top 10.
struct ViewSyndicateStandings: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    /// Sorted by balance, highest first.
    let runners: [Runner]

    @State private var selectedRunner: Runner?

    var body: some View {
        ZStack {
            theme.appBackground(colorScheme).ignoresSafeArea()

            ScrollView {
                StandingsList(runners: runners, selectedRunner: $selectedRunner)
                    .padding(16)
            }
        }
        .navigationTitle("Standings")
        .navigationBarTitleDisplayMode(.inline)
        .sheet(item: $selectedRunner) { runner in
            SheetRunner(runner: runner)
        }
    }
}

/// Ranked runner rows; tapping one selects it. `runners` must already be sorted.
struct StandingsList: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    @AppStorage("bettorId") private var bettorId: Int = 0
    let runners: [Runner]
    @Binding var selectedRunner: Runner?

    var body: some View {
        LazyVStack(spacing: 0) {
            ForEach(Array(runners.enumerated()), id: \.element.id) { index, runner in
                Button {
                    selectedRunner = runner
                } label: {
                    RunnerRow(rank: index + 1, runner: runner, isCurrentUser: runner.bettorId == bettorId)
                }
                .buttonStyle(.plain)
                if index < runners.count - 1 {
                    Divider().padding(.horizontal, 16)
                }
            }
        }
        .background(theme.cardBackground(colorScheme))
        .clipShape(RoundedRectangle(cornerRadius: 14))
    }
}

/// 1st, 2nd, 11th, 21st…
func ordinal(_ n: Int) -> String {
    let suffix: String
    switch (n % 100, n % 10) {
    case (11...13, _): suffix = "th"
    case (_, 1):       suffix = "st"
    case (_, 2):       suffix = "nd"
    case (_, 3):       suffix = "rd"
    default:           suffix = "th"
    }
    return "\(n)\(suffix)"
}

struct RunnerRow: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    let rank: Int
    let runner: Runner
    let isCurrentUser: Bool

    private func badge(_ text: String, prominent: Bool) -> some View {
        Text(text)
            .font(.caption2.weight(.semibold))
            .fixedSize()
            .padding(.horizontal, 6)
            .padding(.vertical, 2)
            .foregroundStyle(prominent ? theme.accent : .secondary)
            .background(prominent ? theme.accent.opacity(0.15) : theme.cardBackgroundProminent(colorScheme))
            .clipShape(Capsule())
    }

    var body: some View {
        HStack(spacing: 14) {
            Text(ordinal(rank))
                .font(.caption.weight(.semibold))
                .foregroundStyle(.secondary)
                .fixedSize()
                .frame(minWidth: 28, alignment: .leading)

            Image(systemName: runner.symbol ?? "person.fill")
                .font(.title2)
                .foregroundStyle(ProfileOption.color(for: runner.color ?? ""))

            HStack(spacing: 6) {
                Text(runner.profileName ?? "Unknown")
                    .font(.body).fontWeight(isCurrentUser ? .semibold : .regular)
                    .lineLimit(1)
                    .minimumScaleFactor(0.75)
                    .foregroundStyle(theme.primaryText(colorScheme))

                if runner.role == "admin" {
                    badge("admin", prominent: true)
                }
                if runner.isPro {
                    badge("degen", prominent: true)
                }
            }
            .layoutPriority(1)

            Spacer()

            HStack(spacing: 3) {
                Image(systemName: "nairasign.circle.fill")
                Text(txnWagerLabel(runner.balance ?? 0)).fontWeight(.semibold)
            }
            .font(.subheadline)
            .foregroundStyle(theme.primaryText(colorScheme))
            .fixedSize()
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 12)
        .background(isCurrentUser ? theme.cardBackgroundProminent(colorScheme) : Color.clear)
    }
}

#if DEBUG
#Preview("ViewSyndicateStandings") {
    NavigationStack {
        ViewSyndicateStandings(runners: Mock.runners)
    }
    .environmentObject(AppTheme())
}
#endif
