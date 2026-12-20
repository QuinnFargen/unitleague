"""Build flat-colour helmet SVGs for NFL (vintage, faces left) and FBS (modern, faces right).

Run from the repo root: python3 icons/build_helmets.py
Writes icons/helmets/*.svg and fills the `svg` column of dbt/seeds/ball/team.csv.
Each team: (shell, facemask, stripe or None, letters or None, letter colour).
"""
import csv, io, re, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "icons" / "helmets"
SEED = ROOT / "dbt" / "seeds" / "ball" / "team.csv"

SHELL = "M60 196C30 164 26 104 62 70C100 34 166 36 200 72C216 90 222 110 222 128L196 130C186 131 180 140 182 150L186 174C188 186 180 196 168 196H60Z"
STRIPE = "M80 86C118 60 170 62 196 92"
EAR = "M77 168a9 9 0 1 0 18 0a9 9 0 1 0 -18 0Z"
MASK = {  # flat style: bar sits level with the bottom of the solid shell
    "vintage": ["M152 196H222"],
    "modern": ["M152 196H212Q234 196 230.2 174.3L222 128"],
}
FACES_RIGHT = {"vintage": False, "modern": True}
LETTER_SIZE = {1: 68, 2: 56, 3: 44, 4: 36}

W, K, GR = "#ffffff", "#111111", "#9aa3b5"  # white, black, facemask grey

NFL = {  # vintage
    21101: (W, "#00338d", "#c60c30", None, None),            # Bills
    21102: (W, "#c9ced6", "#008e97", None, None),            # Dolphins
    21103: ("#b0b7bc", "#c60c30", "#002244", None, None),         # Patriots
    21104: ("#125740", W, None, "JETS", W),                  # Jets
    21201: ("#241773", K, None, None, None),                 # Ravens
    21202: ("#fb4f14", K, K, None, None),                    # Bengals
    21203: ("#ff3c00", W, None, None, None),            # Browns
    21204: (K, "#333333", "#ffb612", None, None),            # Steelers
    21301: ("#03202f", "#a71930", None, None, None),         # Texans
    21302: (W, "#a2aaad", "#002c5f", None, None),            # Colts
    21303: (K, "#333333", "#006778", None, None),                 # Jaguars
    21304: (W, "#4b92db", "#c8102e", "T", "#4b92db"),        # Titans
    21401: ("#002244", "#0b3a75", None, None, None),         # Broncos
    21402: ("#e31837", W, None, "KC", W),                    # Chiefs
    21403: ("#a5acaf", K, K, None, None),                    # Raiders
    21404: (W, "#ffc20e", "#0080c6", None, None),                 # Chargers
    22501: ("#869397", GR, "#041e42", None, None),           # Cowboys
    22502: ("#0b2265", GR, None, "NY", W),                   # Giants
    22503: ("#004c54", K, W, None, None),                 # Eagles
    22504: ("#5a1414", "#ffb612", None, "W", "#ffb612"),     # Commanders
    22601: ("#0b162a", GR, "#c83803", "C", "#c83803"),       # Bears
    22602: ("#b0b7bc", "#0076b6", "#0076b6", None, None),    # Lions
    22603: ("#ffb612", "#203731", "#203731", "G", "#203731"),# Packers
    22604: ("#4f2683", K, W, None, None),                 # Vikings
    22701: (K, GR, "#a71930", None, None),                   # Falcons
    22702: ("#a5acaf", K, "#0085ca", None, None),            # Panthers
    22703: ("#d3bc8d", K, None, None, None),                 # Saints
    22704: ("#34302b", K, "#d50a0a", None, None),                 # Buccaneers
    22801: (W, "#c9ced6", "#97233f", None, None),                 # Cardinals
    22802: ("#003594", "#0b47c1", "#ffa300", None, None),    # Rams
    22803: ("#b3995d", GR, "#aa0000", "SF", "#aa0000"),      # 49ers
    22804: ("#002244", "#0b3a75", W, None, None),         # Seahawks
}

FBS = {  # modern
    50101: ("#d4bf91", K, None, None, None),                 # Army
    50102: (W, "#005035", None, "C", "#005035"),             # Charlotte
    50103: ("#592a8a", "#3c1a63", None, None, None),         # East Carolina
    50104: (W, "#003366", None, None, None),                 # Florida Atlantic
    50105: (W, "#003087", None, None, None),                 # Memphis
    50106: ("#c5b783", "#00205b", None, None, None),         # Navy
    50107: ("#00853e", K, None, None, None),                 # North Texas
    50108: ("#00205b", "#7c7e7f", None, "R", W),             # Rice
    50109: ("#9d2235", W, None, "T", W),                     # Temple
    50110: (W, "#006747", None, None, None),                 # Tulane
    50111: ("#c8a951", "#002d72", None, None, None),         # Tulsa
    50112: (W, "#1e6b52", None, None, None),                 # UAB
    50113: ("#cfc493", "#006747", None, None, None),         # South Florida
    50114: ("#0c2340", "#f15a22", None, None, None),         # UTSA
    50201: ("#d4bf91", "#8a100b", None, "BC", "#8a100b"),    # Boston College
    50202: ("#003262", "#fdb515", None, "CAL", "#fdb515"),   # California
    50203: ("#f56600", W, None, None, None),                 # Clemson
    50204: (W, "#003087", None, "DUKE", "#003087"),          # Duke
    50205: ("#ceb888", "#782f40", None, None, None),         # Florida State
    50206: ("#b3a369", "#857437", None, "GT", W),            # Georgia Tech
    50207: ("#ad0000", "#6e0000", None, None, None),         # Louisville
    50208: (W, "#005030", "#005030", "U", "#f47321"),        # Miami (FL)
    50209: ("#7bafd4", W, None, "NC", W),                    # North Carolina
    50210: (W, "#cc0000", None, None, None),                 # NC State
    50211: ("#ffb81c", "#003594", None, "PITT", "#003594"),  # Pittsburgh
    50212: (W, "#cc0035", "#354ca1", None, None),            # SMU
    50213: (W, "#8c1515", None, "S", "#8c1515"),             # Stanford
    50214: ("#f76900", "#002d72", None, "S", "#002d72"),      # Syracuse
    50215: ("#232d4b", "#f84c1e", None, "V", "#f84c1e"),      # Virginia
    50216: ("#630031", "#3d001e", None, "VT", "#e5751f"),     # Virginia Tech
    50217: (K, "#333333", None, "WF", "#9e7e38"),            # Wake Forest
    50301: ("#e84a27", "#13294b", None, "I", "#13294b"),      # Illinois
    50302: ("#990000", W, W, "IU", W),                       # Indiana
    50303: (K, "#333333", "#ffcd00", None, None),            # Iowa: gold stripe
    50304: (K, "#444444", "#ffd520", None, None),            # Maryland
    50305: ("#7a0019", "#5b0013", None, "M", "#ffcc33"),      # Minnesota
    50306: ("#18453b", W, None, None, None),                 # Michigan State
    50307: ("#00274c", "#ffcb05", "#ffcb05", None, None),    # Michigan
    50308: (W, "#e41c38", "#e41c38", "N", "#e41c38"),        # Nebraska
    50309: ("#4e2a84", W, None, "N", W),                     # Northwestern
    50310: ("#154733", "#fee123", None, "O", "#fee123"),      # Oregon
    50311: ("#c0c0c0", "#888888", "#bb0000", None, None),    # Ohio State
    50312: (W, "#041e42", "#041e42", None, None),            # Penn State
    50313: ("#cfb991", K, K, "P", K),                        # Purdue
    50314: ("#cc0033", W, None, "R", W),                     # Rutgers
    50315: ("#f2a900", "#2d68c4", "#2d68c4", "UCLA", "#2d68c4"),  # UCLA
    50316: ("#990000", GR, "#ffcc00", None, None),           # USC
    50317: ("#e8d3a2", "#4b2e83", None, "W", "#4b2e83"),      # Washington
    50318: (W, "#c5050c", None, "W", "#c5050c"),             # Wisconsin
    50401: (W, "#003366", None, "A", "#cc0033"),             # Arizona
    50402: ("#ffc627", "#8c1d40", None, None, None),         # Arizona State
    50403: ("#154734", "#003015", None, "BU", "#ffb81c"),     # Baylor
    50404: (W, "#002e5d", None, "Y", "#002e5d"),             # BYU
    50405: (K, "#333333", None, "C", "#e00122"),             # Cincinnati
    50406: (K, W, None, None, None),                         # Colorado: white facemask
    50407: ("#c8102e", K, None, None, None),                 # Iowa State
    50408: ("#c9c9c9", "#888888", None, None, None),         # Kansas State
    50409: ("#0051ba", "#00337a", None, None, None),         # Kansas
    50410: (K, "#ff7300", None, None, None),                 # Oklahoma State
    50411: (W, "#4d1979", None, "TCU", "#4d1979"),           # TCU
    50412: (K, "#cc0000", None, "T", "#cc0000"),             # Texas Tech
    50413: (W, K, None, "UCF", K),                           # UCF
    50414: ("#c8102e", W, None, "UH", W),                    # Houston
    50415: ("#cc0000", W, None, "U", W),                     # Utah
    50416: ("#002855", "#eaaa00", "#eaaa00", "WV", "#eaaa00"),  # West Virginia
    50501: (W, "#081e3f", None, None, None),                 # FIU
    50502: ("#cc0000", K, None, None, None),                 # Jacksonville State
    50503: ("#fdbb30", K, None, "K", K),                     # Kennesaw State
    50504: (W, "#c41230", None, "LU", "#c41230"),            # Liberty
    50505: (W, "#e31b23", None, "LT", "#e31b23"),            # Louisiana Tech
    50506: (W, "#0066cc", None, "MT", "#0066cc"),            # Middle Tennessee
    50507: ("#8c0b42", "#3d0a10", None, None, None),         # New Mexico State
    50508: ("#f47321", "#14294b", None, "SH", W),            # Sam Houston
    50509: (W, "#041e42", None, "UTEP", "#041e42"),          # UTEP
    50510: (W, "#c60c30", None, "WKU", "#c60c30"),           # Western Kentucky
    50601: ("#000e2f", GR, None, None, None),                # UConn
    50602: (W, "#881c1c", None, None, None),                 # UMass
    50603: ("#c99700", "#0c2340", None, None, None),         # Notre Dame
    50701: ("#a89968", "#a89968", None, "A", "#041e42"),     # Akron
    50702: (W, "#ba0c2f", None, None, None),                 # Ball State
    50703: ("#fe5000", "#4f2c1d", None, "BG", "#4f2c1d"),     # Bowling Green
    50704: ("#005bbb", GR, None, None, None),                # Buffalo
    50705: ("#6a0032", "#ffc82e", None, "C", "#ffc82e"),      # Central Michigan
    50706: ("#006633", GR, None, "E", W),                    # Eastern Michigan
    50707: (W, "#002664", None, "K", "#002664"),             # Kent State
    50708: (W, "#c3142d", None, "M", "#c3142d"),             # Miami (OH)
    50709: (K, "#333333", None, "NIU", "#c8102e"),           # Northern Illinois
    50710: (W, "#00694e", None, "OHIO", "#00694e"),          # Ohio
    50711: ("#15397f", "#ffcc00", None, None, None),         # Toledo
    50712: (W, "#6c4023", None, None, None),                 # Western Michigan
    50801: (W, "#003087", None, None, None),                 # Air Force
    50802: ("#0033a0", GR, None, None, None),                # Boise State
    50803: ("#1e4d2b", "#c8c372", None, None, None),         # Colorado State
    50804: ("#db0032", "#002e6d", None, None, None),         # Fresno State
    50805: (K, "#333333", None, "H", "#024731"),             # Hawaii
    50806: ("#a7a8aa", "#ba0c2f", None, None, None),         # New Mexico
    50807: ("#c2c7cc", "#003366", None, None, None),         # Nevada
    50808: ("#a6192e", K, None, None, None),                 # San Diego State
    50809: (W, "#0055a2", None, None, None),                 # San Jose State
    50810: ("#cf0a2c", "#b1b3b3", None, "UNLV", W),          # UNLV
    50811: ("#0f2439", W, None, "U", W),                     # Utah State
    50812: (W, "#492f24", None, None, None),                 # Wyoming
    50901: (K, "#dc4405", None, None, None),                 # Oregon State
    50902: ("#981e32", "#5e6a71", None, None, None),         # Washington State
    51001: ("#9d2235", "#6b1424", None, None, None),         # Arkansas
    51002: (W, "#0c2340", "#0c2340", "AU", "#0c2340"),       # Auburn
    51003: ("#9e1b32", GR, W, None, None),                   # Alabama
    51004: ("#fa4616", "#0021a5", None, None, None),         # Florida
    51005: ("#0033a0", W, None, "UK", W),                    # Kentucky
    51006: ("#fdd023", "#461d7c", "#461d7c", "LSU", "#461d7c"),  # LSU
    51007: (K, "#333333", "#f1b82d", None, None),            # Missouri: gold stripe
    51008: ("#5d1725", W, None, None, None),                 # Mississippi State
    51009: ("#841617", W, None, "OU", W),                    # Oklahoma
    51010: ("#14213d", "#ce1126", None, None, None),         # Ole Miss
    51011: (W, K, "#73000a", None, None),                    # South Carolina
    51012: (W, "#ff8200", "#ff8200", "T", "#ff8200"),        # Tennessee
    51013: (W, "#bf5700", None, None, None),                 # Texas
    51014: ("#500000", W, None, "ATM", W),                   # Texas A&M
    51015: ("#ba0c2f", GR, K, "G", K),                       # Georgia
    51016: ("#cfae70", K, W, "V", W),                        # Vanderbilt: gold, white V and stripe
    51101: (K, "#333333", None, "A", "#ffcc00"),             # Appalachian State
    51102: (W, "#cc092f", None, None, None),                 # Arkansas State
    51103: ("#006f71", K, None, None, None),                 # Coastal Carolina: teal
    51104: ("#011e41", W, None, "GS", W),                    # Georgia Southern
    51105: ("#0039a6", "#00257a", None, None, None),         # Georgia State
    51106: (W, "#450084", None, "JMU", "#450084"),           # James Madison
    51107: ("#ce181e", K, None, None, None),                 # Louisiana
    51108: (W, K, None, "M", "#00b140"),                     # Marshall
    51109: ("#7c9fd0", "#003057", None, "ODU", "#003057"),   # Old Dominion
    51110: (K, "#333333", "#ffab00", None, None),            # Southern Miss: gold stripe
    51111: ("#e5e5e5", "#8a2432", None, "T", "#8a2432"),      # Troy
    51112: ("#b9a26c", "#501214", None, None, None),         # Texas State
    51113: (W, "#800029", None, "ULM", "#800029"),           # Louisiana-Monroe
    51114: (W, "#bf0d3e", None, None, None),                 # South Alabama
    59036: ("#00539f", "#002f5f", "#ffd200", None, None),    # Delaware
    59037: (W, "#5e0009", None, None, None),                 # Missouri State
}


def helmet(tid, kind, shell, mask, stripe, letters, lcol):
    right = FACES_RIGHT[kind]
    flip = (lambda b: b) if right else (lambda b: f'<g transform="translate(256 0) scale(-1 1)">{b}</g>')
    text = ""
    if letters:
        size = LETTER_SIZE[len(letters)]
        x = 120 if right else 136
        y = 146 - round((68 - size) * 0.3)
        text = (f'<text x="{x}" y="{y}" font-size="{size}" font-family="Arial Black, Arial, Helvetica, sans-serif" '
                f'font-weight="900" text-anchor="middle" fill="{{}}">{letters}</text>')
    ear = flip('<path d="' + EAR + '" fill="#000"/>')
    cut = f'<mask id="cut{tid}"><rect width="256" height="256" fill="#fff"/>{ear}{text.format("#000")}</mask>'
    body = flip(f'<path d="{SHELL}" fill="{shell}" stroke="{shell}" stroke-width="16" stroke-linejoin="round"/>')
    bars = flip(f'<g fill="none" stroke="{mask}" stroke-width="16" stroke-linecap="round" stroke-linejoin="round">'
                + "".join(f'<path d="{d}"/>' for d in MASK[kind]) + "</g>")
    st = flip(f'<path d="{STRIPE}" fill="none" stroke="{stripe}" stroke-width="14" stroke-linecap="round"/>') if stripe else ""
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 256"><defs>{cut}</defs>'
            f'<g mask="url(#cut{tid})">{body}</g>{bars}{st}{text.format(lcol) if letters else ""}</svg>\n')


def main():
    raw = SEED.read_text()
    nl = "\r\n" if "\r\n" in raw else "\n"
    rows = list(csv.reader(io.StringIO(raw)))
    head = rows[0]
    if "svg" not in head:
        head.append("svg")
        for r in rows[1:]:
            r.append("")
    i_id, i_league, i_conf, i_name, i_svg = (head.index(c) for c in ("team_id", "league_id", "conf", "name", "svg"))
    OUT.mkdir(parents=True, exist_ok=True)
    styles = {**{k: ("vintage", v) for k, v in NFL.items()}, **{k: ("modern", v) for k, v in FBS.items()}}
    seen = set()
    for r in rows[1:]:
        tid = int(r[i_id])
        is_target = r[i_league] == "2" or (r[i_league] == "5" and r[i_conf] == "FBS")
        if not is_target:
            continue
        assert tid in styles, f"no helmet style for {tid} {r[i_name]}"
        kind, spec = styles[tid]
        assert spec[3] is None or len(spec[3]) <= 4, tid
        fname = f"{tid}_{re.sub(r'[^a-z0-9]+', '_', r[i_name].lower()).strip('_')}.svg"
        (OUT / fname).write_text(helmet(tid, kind, *spec))
        r[i_svg] = fname
        seen.add(tid)
    assert seen == set(styles), f"styles with no team row: {set(styles) - seen}"
    out = io.StringIO()
    csv.writer(out, lineterminator=nl).writerows(rows)
    SEED.write_text(out.getvalue())
    print(f"{len(seen)} helmets written to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
