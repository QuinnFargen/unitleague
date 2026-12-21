import SwiftUI

struct SheetSyndicateStart: View {
    @EnvironmentObject private var theme: AppTheme
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.dismiss) private var dismiss
    @AppStorage("bettorId") private var bettorId: Int = 0
    @Binding var syndicate: Syndicate

    @State var runners: [Runner] = []
    @State private var isLoading = false
    @State private var isStarting = false
    @State private var errorMessage: String?

    private var unpaid: [Runner] { runners.filter(\.needsPayment) }
    private var covered: [Runner] { runners.filter { !$0.needsPayment } }

    var body: some View {
        NavigationStack {
            ZStack {
                theme.appBackground(colorScheme).ignoresSafeArea()

                ScrollView {
                    VStack(alignment: .leading, spacing: 28) {
                        if isLoading && runners.isEmpty {
                            ProgressView().frame(maxWidth: .infinity)
                        }

                        if !runners.isEmpty {
                            Text("Starting locks in \(runners.count) runners and gives each one \(syndicate.startUnits ?? 0) units. Every runner needs a spot: pro members are always covered, everyone else uses their free or a pre-paid syndicate.")
                                .font(.subheadline)
                                .foregroundStyle(.secondary)
                        }

                        if !covered.isEmpty {
                            section(title: "Covered", runners: covered)
                        }

                        if !unpaid.isEmpty {
                            section(title: "Needs Payment", runners: unpaid)
                            paywall
                        }

                        if let errorMessage {
                            Text(errorMessage)
                                .font(.caption)
                                .foregroundStyle(theme.error)
                        }

                        if !runners.isEmpty {
                            Button {
                                Task { await start() }
                            } label: {
                                HStack(spacing: 8) {
                                    if isStarting { ProgressView().scaleEffect(0.8) }
                                    Text(unpaid.isEmpty ? "Start League" : "Pay $\(unpaid.count) & Start League")
                                        .font(.body).fontWeight(.medium)
                                }
                                .foregroundStyle(theme.accent)
                                .frame(maxWidth: .infinity)
                                .padding(.vertical, 14)
                                .background(theme.accent.opacity(0.12))
                                .clipShape(RoundedRectangle(cornerRadius: 12))
                            }
                            .disabled(isStarting || isLoading)
                        }
                    }
                    .padding(16)
                    .padding(.bottom, 24)
                }
            }
            .navigationTitle("Start League")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") { dismiss() }
                }
            }
            .task { await load() }
        }
        .interactiveDismissDisabled(isStarting)
    }

    // shortcut: placeholder paywall, nothing is charged; replace with StoreKit before taking money
    private var paywall: some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack {
                Text("\(unpaid.count) × $1")
                    .foregroundStyle(.secondary)
                Spacer()
                Text("$\(unpaid.count)")
                    .font(.title2.weight(.semibold))
                    .foregroundStyle(theme.primaryText(colorScheme))
            }
            Text("Demo checkout. You won't be charged.")
                .font(.caption)
                .foregroundStyle(.secondary)
        }
        .padding()
        .background(theme.cardBackground(colorScheme))
        .clipShape(RoundedRectangle(cornerRadius: 14))
    }

    private func section(title: String, runners: [Runner]) -> some View {
        VStack(alignment: .leading, spacing: 10) {
            Text(title)
                .font(.caption.weight(.semibold))
                .foregroundStyle(.secondary)
            VStack(spacing: 0) {
                ForEach(runners) { runner in
                    HStack(spacing: 14) {
                        Image(systemName: runner.symbol ?? "person.fill")
                            .font(.title2)
                            .foregroundStyle(ProfileOption.color(for: runner.color ?? ""))
                        Text(runner.profileName ?? "Unknown")
                            .foregroundStyle(theme.primaryText(colorScheme))
                        Spacer()
                        Text(status(runner))
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                    }
                    .padding(.horizontal, 16)
                    .padding(.vertical, 12)
                    if runner.id != runners.last?.id {
                        Divider().padding(.horizontal, 16)
                    }
                }
            }
            .background(theme.cardBackground(colorScheme))
            .clipShape(RoundedRectangle(cornerRadius: 14))
        }
    }

    private func status(_ runner: Runner) -> String {
        if runner.isPro { return "Degen" }
        if runner.needsPayment { return "$1" }
        return "Free / pre-paid (\(runner.prepaidSyndicates ?? 0) left)"
    }

    private func load() async {
        isLoading = true
        do {
            runners = try await RunnerService().fetchRunner(syndicateId: syndicate.syndicateId)
        } catch {
            errorMessage = error.localizedDescription
        }
        isLoading = false
    }

    private func start() async {
        isStarting = true
        errorMessage = nil
        do {
            syndicate = try await SyndicateService().startSyndicate(
                syndicateId: syndicate.syndicateId, bettorId: bettorId, paidCount: unpaid.count
            )
            dismiss()
        } catch {
            errorMessage = error.localizedDescription
            await load()  // someone may have joined or spent a spot since the sheet opened
        }
        isStarting = false
    }
}

#if DEBUG
#Preview("SheetSyndicateStart") {
    SheetSyndicateStart(syndicate: .constant(Mock.syndicate), runners: Mock.runners)
        .environmentObject(AppTheme())
}
#endif
