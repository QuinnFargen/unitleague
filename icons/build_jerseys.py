"""Build flat-colour NHL jersey SVGs, in the style of build_helmets.py.

Run from the repo root: python3 icons/build_jerseys.py
Writes icons/jerseys/*.svg and fills the `svg` column of dbt/seeds/ball/team.csv for NHL teams.
Letters only where the team's logo itself shows letters (max 4), as with the helmets.
Colours read from the 2025-26 NHL logo sheet.
"""
import csv, io, re, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "icons" / "jerseys"
SEED = ROOT / "dbt" / "seeds" / "ball" / "team.csv"
FONT = 'font-family="Arial Black, Arial, Helvetica, sans-serif" font-weight="900" text-anchor="middle"'
W, K = "#ffffff", "#000000"

JERSEY_SLEEVES = "M76 54L44 70L24 194L54 200L68 112ZM180 54L212 70L232 194L202 200L188 112Z"
JERSEY_TORSO = "M76 54L106 44Q128 64 150 44L180 54L188 112L188 222L68 222L68 112Z"
JERSEY_LETTER = {1: 60, 2: 52, 3: 44, 4: 36}

NHL = {  # body (home colour), stripe (sleeves, hem, collar), letters, letter colour
    31101: (K, "#fcb514", "B", "#fcb514"),          # Bruins
    31102: ("#003087", "#ffb81c", None, None),      # Sabres
    31103: ("#ce1126", W, None, None),              # Red Wings
    31104: ("#c8102e", "#041e42", "FLA", W),        # Panthers
    31105: ("#af1e2d", "#192168", "CH", W),         # Canadiens
    31106: (K, "#c52032", None, None),              # Senators
    31107: ("#002868", W, None, None),              # Lightning
    31108: ("#00205b", W, None, None),              # Maple Leafs: wordmark too long
    31201: ("#ce1126", K, None, None),              # Hurricanes
    31202: ("#002654", "#ce1126", None, None),      # Blue Jackets
    31203: ("#ce1126", K, "NJ", W),                 # Devils
    31204: ("#00539b", "#f47d30", "NY", W),         # Islanders
    31205: ("#0038a8", "#ce1126", "NYR", W),        # Rangers
    31206: ("#f74902", K, "P", K),                  # Flyers
    31207: (K, "#fcb514", None, None),              # Penguins
    31208: ("#c8102e", "#041e42", None, None),      # Capitals: wordmark too long
    32301: ("#cf0a2c", K, None, None),              # Blackhawks
    32302: ("#6f263d", "#236192", "A", W),          # Avalanche
    32303: ("#006847", K, "D", W),                  # Stars
    32304: ("#154734", "#a6192e", None, None),      # Wild
    32305: ("#ffb81c", "#041e42", None, None),      # Predators
    32306: ("#002f87", "#fcb514", None, None),      # Blues
    32307: (K, "#71afe5", None, None),              # Mammoth
    32308: ("#041e42", "#ac162c", None, None),      # Jets
    32401: (K, "#fc4c02", None, None),              # Ducks
    32402: ("#c8102e", "#f1be48", "C", "#f1be48"),  # Flames
    32403: ("#041e42", "#fc4c02", None, None),      # Oilers: wordmark too long
    32404: (K, "#a2aaad", None, None),              # Kings: wordmark too long
    32405: ("#006d75", K, None, None),              # Sharks
    32406: ("#001628", "#99d9d9", "S", "#99d9d9"),  # Kraken
    32407: ("#00205b", "#00843d", None, None),      # Canucks
    32408: ("#333f48", "#b4975a", None, None),      # Golden Knights
}


def jersey(tid, body, stripe, letters, lcol):
    text = ""
    if letters:
        size = JERSEY_LETTER[len(letters)]
        text = f'<text x="128" y="{146 - round((60 - size) * 0.25)}" font-size="{size}" {FONT} fill="{lcol}">{letters}</text>'
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 256"><defs><mask id="sl{tid}">'
            f'<path d="{JERSEY_SLEEVES}" fill="#fff" stroke="#fff" stroke-width="12" stroke-linejoin="round"/></mask></defs>'
            f'<g fill="{body}" stroke="{body}" stroke-width="12" stroke-linejoin="round"><path d="{JERSEY_SLEEVES}"/><path d="{JERSEY_TORSO}"/></g>'
            f'<g mask="url(#sl{tid})" fill="{stripe}"><rect y="140" width="256" height="12"/><rect y="160" width="256" height="8"/></g>'
            f'<g fill="{stripe}"><rect x="62" y="192" width="132" height="12"/><rect x="62" y="210" width="132" height="8"/></g>'
            f'<path d="M106 44Q128 64 150 44" fill="none" stroke="{stripe}" stroke-width="8" stroke-linecap="round"/>'
            f'<path d="M114 50L128 74L142 50" fill="none" stroke="{stripe}" stroke-width="8" stroke-linecap="round" stroke-linejoin="round"/>'
            f'{text}</svg>\n')


def main():
    raw = SEED.read_text()
    nl = "\r\n" if "\r\n" in raw else "\n"
    rows = list(csv.reader(io.StringIO(raw)))
    head = rows[0]
    i_id, i_league, i_name, i_svg = (head.index(c) for c in ("team_id", "league_id", "name", "svg"))
    OUT.mkdir(exist_ok=True)
    seen = set()
    for r in rows[1:]:
        if r[i_league] != "3":
            continue
        tid = int(r[i_id])
        assert tid in NHL, f"no style for {tid} {r[i_name]}"
        fname = f"{tid}_{re.sub(r'[^a-z0-9]+', '_', r[i_name].lower()).strip('_')}.svg"
        (OUT / fname).write_text(jersey(tid, *NHL[tid]))
        r[i_svg] = fname
        seen.add(tid)
    assert seen == set(NHL), f"styles with no team row: {set(NHL) - seen}"
    buf = io.StringIO()
    csv.writer(buf, lineterminator=nl).writerows(rows)
    SEED.write_text(buf.getvalue())
    print(f"{len(seen)} jerseys written to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
