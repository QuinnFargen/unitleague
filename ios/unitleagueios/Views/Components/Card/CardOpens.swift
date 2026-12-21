import SwiftUI

/// "Opens" title over one capsule per league. `cell` wraps each capsule in its action; the Open is nil if the league has none.
struct CardOpens<Cell: View>: View {
    @EnvironmentObject private var theme: AppTheme

    let leagueOpens: [LeagueOpen]
    let selectedSyndicateId: Int
    @ViewBuilder let cell: (Syndicate?, AnyView) -> Cell

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Opens")
                .font(.headline)
                .foregroundStyle(.secondary)

            HStack(spacing: 8) {
                ForEach(leagueOpens) { item in
                    cell(item.syndicate, AnyView(capsule(item)))
                }
            }
        }
    }

    /// Green while the league's Open is on, red when it's over or doesn't exist yet.
    private func capsule(_ item: LeagueOpen) -> some View {
        let isOpen = item.league.isOpen ?? false
        let isSelected = item.syndicate?.syndicateId == selectedSyndicateId
        let year = item.syndicate?.yr.map { String($0) }
        let tint = isOpen ? theme.win : theme.loss
        return VStack(spacing: 4) {
            Image(systemName: item.league.sportIcon)
                .font(.title3)
                .frame(height: 24)
            Text(item.league.abbr)
                .font(.caption2.weight(.semibold))
            Text(year ?? "—")
                .font(.caption2)
        }
        .foregroundStyle(tint)
        .frame(maxWidth: .infinity)
        .padding(.vertical, 8)
        .background(tint.opacity(0.15))
        .clipShape(RoundedRectangle(cornerRadius: 10))
        .overlay {
            if isSelected { RoundedRectangle(cornerRadius: 10).stroke(theme.accent, lineWidth: 2) }
        }
        .contentShape(Rectangle())
        .accessibilityElement(children: .ignore)
        .accessibilityLabel([item.league.abbr, "Open", year].compactMap { $0 }.joined(separator: " ") + (isOpen ? ", open" : ", closed"))
        .accessibilityAddTraits(isSelected ? .isSelected : [])
    }
}

#Preview {
    CardOpens(leagueOpens: [], selectedSyndicateId: 0) { _, capsule in capsule }
        .environmentObject(AppTheme())
}
