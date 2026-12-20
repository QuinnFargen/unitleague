"""Build flat-colour basketball shoe SVGs for NBA and college basketball, in the style of build_caps.py.

Run from the repo root: python3 icons/build_shoes.py
Writes icons/shoes/*.svg, icons/shoes.html (a viewer) and fills the `svg` column of dbt/seeds/ball/team.csv for leagues 1 (NBA) and 6 (CBB).
Each team: (upper, toe cap, letters, letter colour). Black outline, white sole band.
"""
import csv, io, re, pathlib
from xml.sax.saxutils import escape

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "icons" / "shoes"
SEED = ROOT / "dbt" / "seeds" / "ball" / "team.csv"
FONT = 'font-family="Arial Black, Arial, Helvetica, sans-serif" font-weight="900" text-anchor="middle"'
W, K = "#ffffff", "#000000"

UPPER = "M50 56L118 48L176 120C220 120 236 140 236 166L236 182L164 194L42 194L42 120Z"
TOE = "M176 120C220 120 236 140 236 166L176 174.3Z"
SOLE = "M42 176L164 176L236 166L236 182L164 194L42 194Z"
LACES = "M128.4 75.2L142.4 64M140 89.6L154 78.4M151.6 104L165.6 92.8"
LETTER = {1: 64, 2: 50, 3: 38, 4: 30}

TEAMS = {
    # NBA
    11101: ("#007a33", "#ba9653", "C", W),           # Celtics
    11102: (K, W, "B", W),                           # Nets
    11103: ("#006bb6", "#f58426", "NY", "#f58426"),  # Knicks
    11104: ("#006bb6", "#ed174c", "76", W),          # 76ers
    11105: ("#ce1141", K, "R", W),                   # Raptors
    11201: ("#ce1141", K, "B", W),                   # Bulls
    11202: ("#860038", "#fdbb30", "C", "#fdbb30"),   # Cavaliers
    11203: ("#1d42ba", "#c8102e", "D", W),           # Pistons
    11204: ("#002d62", "#fdbb30", "P", "#fdbb30"),   # Pacers
    11205: ("#00471b", "#eee1c6", "M", "#eee1c6"),   # Bucks
    11301: ("#e03a3e", "#26282a", "A", W),           # Hawks
    11302: ("#00788c", "#1d1160", "C", W),           # Hornets
    11303: ("#98002e", "#f9a01b", "H", W),           # Heat
    11304: ("#0077c0", K, "O", W),                   # Magic
    11305: ("#002b5c", "#e31837", "W", W),           # Wizards
    12401: ("#0e2240", "#fec524", "N", "#fec524"),   # Nuggets
    12402: ("#0c2340", "#78be20", "M", "#78be20"),   # Timberwolves
    12403: ("#007ac1", "#ef3b24", "OKC", W),         # Thunder
    12404: ("#e03a3e", K, "P", W),                   # Trail Blazers
    12405: ("#f9a01b", K, "J", K),                   # Jazz
    12501: ("#1d428a", "#ffc72c", "GS", "#ffc72c"),  # Warriors
    12502: ("#1d428a", "#c8102e", "LA", W),          # Clippers
    12503: ("#552583", "#fdb927", "LA", "#fdb927"),  # Lakers
    12504: (K, "#e56020", "S", "#e56020"),           # Suns
    12505: ("#5a2d81", "#63727a", "K", W),           # Kings
    12601: ("#00538c", "#b8c4ca", "M", W),           # Mavericks
    12602: ("#ce1141", K, "R", W),                   # Rockets
    12603: ("#5d76a9", "#12173f", "M", "#12173f"),   # Grizzlies
    12604: ("#0c2340", "#c8102e", "NO", W),          # Pelicans
    12605: (K, "#c4ced4", "S", "#c4ced4"),           # Spurs
    # College basketball
    60101: ("#d42121", K, "D", W),                   # Davidson
    60102: ("#ce1141", "#004b8d", "UD", W),          # Dayton
    60103: ("#006633", "#ffcc33", "GM", "#ffcc33"),  # George Mason
    60104: ("#033c5a", "#aa9868", "GW", "#aa9868"),  # George Washington
    60105: ("#00205b", "#ffc72c", "L", "#ffc72c"),   # La Salle
    60106: ("#861f41", "#ffb81c", "L", "#ffb81c"),   # Loyola (IL)
    60107: ("#75b2dd", "#002147", "RI", "#002147"),  # Rhode Island
    60108: ("#000066", "#990000", "UR", W),          # Richmond
    60109: ("#54241b", W, "SBU", W),                 # St. Bonaventure
    60110: ("#9e1b32", K, "SJU", W),                 # Saint Joseph's
    60111: ("#003da5", W, "SLU", W),                 # Saint Louis
    60112: ("#881c1c", K, "UM", W),                  # Massachusetts
    60113: ("#ffb300", K, "VCU", K),                 # VCU
    60201: ("#046a38", "#b9975b", "C", W),           # Charlotte
    60202: ("#003366", "#cc0000", "FAU", W),         # Florida Atlantic
    60203: ("#003087", "#898d8d", "M", W),           # Memphis
    60204: ("#00853e", K, "N", W),                   # North Texas
    60205: ("#00205b", "#c1c6c8", "R", W),           # Rice
    60206: ("#cc0035", "#0033a0", "SMU", W),         # SMU
    60207: ("#9d2235", W, "T", W),                   # Temple
    60208: ("#002d72", "#c5b783", "TU", "#c5b783"),  # Tulsa
    60209: ("#1e6b52", "#f4c300", "UAB", "#f4c300"), # UAB
    60210: ("#006747", "#cfc493", "USF", "#cfc493"), # South Florida
    60211: ("#0c2340", "#f15a22", "UTSA", "#f15a22"),# UTSA
    60212: ("#ffcd00", K, "WSU", K),                 # Wichita State
    60301: ("#98002e", "#bc9b6a", "BC", "#bc9b6a"),  # Boston College
    60302: ("#003262", "#fdb515", "CAL", "#fdb515"), # California
    60303: ("#f56600", "#522d80", "C", W),           # Clemson
    60304: ("#00539b", W, "D", W),                   # Duke
    60305: ("#782f40", "#ceb888", "FS", "#ceb888"),  # Florida State
    60306: ("#b3a369", "#003057", "GT", "#003057"),  # Georgia Tech
    60307: ("#ad0000", K, "L", W),                   # Louisville
    60308: ("#7bafd4", "#13294b", "NC", "#13294b"),  # North Carolina
    60309: ("#cc0000", K, "NCS", W),                 # NC State
    60310: ("#0c2340", "#c99700", "ND", "#c99700"),  # Notre Dame
    60311: ("#003594", "#ffb81c", "P", "#ffb81c"),   # Pittsburgh
    60312: ("#8c1515", W, "S", W),                   # Stanford
    60313: ("#f76900", "#002d72", "S", "#002d72"),   # Syracuse
    60314: ("#f47321", "#005030", "U", "#005030"),   # Miami (FL)
    60315: ("#232d4b", "#f84c1e", "V", "#f84c1e"),   # Virginia
    60316: ("#630031", "#cf4420", "VT", "#cf4420"),  # Virginia Tech
    60317: ("#9e7e38", K, "WF", K),                  # Wake Forest
    60401: ("#46166b", "#eeb211", "UA", "#eeb211"),  # Albany
    60402: (K, "#fdb515", "UMBC", "#fdb515"),        # UMBC
    60403: ("#154734", "#ffd416", "UVM", "#ffd416"), # Vermont
    60501: ("#c41e3a", W, "AP", W),                  # Austin Peay
    60502: ("#861f41", W, "EKU", W),                 # Eastern Kentucky
    60503: ("#00205b", "#00843d", "FGCU", W),        # Florida Gulf Coast
    60601: (K, "#ffcd00", "I", "#ffcd00"),           # Iowa
    60602: ("#e84a27", "#13294b", "I", "#13294b"),   # Illinois
    60603: ("#990000", W, "IU", W),                  # Indiana
    60604: ("#e21833", "#ffd200", "M", W),           # Maryland
    60605: ("#00274c", "#ffcb05", "M", "#ffcb05"),   # Michigan
    60606: ("#18453b", W, "S", W),                   # Michigan State
    60607: ("#7a0019", "#ffcc33", "M", "#ffcc33"),   # Minnesota
    60608: ("#e41c38", W, "N", W),                   # Nebraska
    60609: ("#4e2a84", W, "N", W),                   # Northwestern
    60610: ("#bb0000", "#666666", "O", W),           # Ohio State
    60611: ("#154733", "#fee123", "O", "#fee123"),   # Oregon
    60612: ("#041e42", W, "PSU", W),                 # Penn State
    60613: ("#cfb991", K, "P", K),                   # Purdue
    60614: ("#cc0033", K, "R", W),                   # Rutgers
    60615: ("#2d68c4", "#f2a900", "UCLA", "#f2a900"),# UCLA
    60616: ("#990000", "#ffc72c", "SC", "#ffc72c"),  # USC
    60617: ("#4b2e83", "#b7a57a", "W", "#b7a57a"),   # Washington
    60618: ("#c5050c", W, "W", W),                   # Wisconsin
    60701: ("#cc0033", "#003366", "A", W),           # Arizona
    60702: ("#8c1d40", "#ffc627", "ASU", "#ffc627"), # Arizona State
    60703: ("#154734", "#ffb81c", "B", "#ffb81c"),   # Baylor
    60704: ("#002e5d", W, "Y", W),                   # BYU
    60705: ("#e00122", K, "C", W),                   # Cincinnati
    60706: (K, "#cfb87c", "CU", "#cfb87c"),          # Colorado
    60707: ("#c8102e", W, "UH", W),                  # Houston
    60708: ("#c8102e", "#f1be48", "I", "#f1be48"),   # Iowa State
    60709: ("#0051ba", "#e8000d", "KU", W),          # Kansas
    60710: ("#512888", W, "K", W),                   # Kansas State
    60711: ("#ff7300", K, "OSU", K),                 # Oklahoma State
    60712: ("#4d1979", W, "TCU", W),                 # TCU
    60713: ("#cc0000", K, "TT", W),                  # Texas Tech
    60714: (K, "#ffc904", "UCF", "#ffc904"),         # UCF
    60715: ("#cc0000", W, "U", W),                   # Utah
    60716: ("#002855", "#eaaa00", "WV", "#eaaa00"),  # West Virginia
    60801: ("#13294b", W, "B", W),                   # Butler
    60802: ("#000e2f", W, "UC", W),                  # UConn
    60803: ("#005ca9", W, "C", W),                   # Creighton
    60804: ("#005eb8", "#e4002b", "D", W),           # DePaul
    60805: ("#041e42", "#8d817b", "G", W),           # Georgetown
    60806: ("#003366", "#ffcc00", "M", "#ffcc00"),   # Marquette
    60807: (K, "#c0c0c0", "PC", W),                  # Providence
    60808: ("#004488", "#a2aaad", "SH", W),          # Seton Hall
    60809: ("#ba0c2f", W, "SJ", W),                  # St. John's
    60810: ("#00205b", "#13b5ea", "V", W),           # Villanova
    60811: ("#0c2340", "#9ea2a2", "X", W),           # Xavier
    60901: ("#c2011b", W, "R", W),                   # Radford
    60902: ("#862633", "#ffc72c", "W", "#ffc72c"),   # Winthrop
    61001: ("#a10022", K, "EWU", W),                 # Eastern Washington
    61002: ("#70003c", "#999999", "UM", W),          # Montana
    61003: ("#003466", "#ffd200", "NAU", "#ffd200"), # Northern Arizona
    61004: ("#154734", W, "PSU", W),                 # Portland State
    61005: ("#492365", W, "W", W),                   # Weber State
    61101: ("#00274c", "#ff7900", "CSF", "#ff7900"), # Cal State Fullerton
    61102: ("#d22030", K, "CSUN", W),                # Cal State Northridge
    61103: ("#024731", W, "H", W),                   # Hawaii
    61104: (K, "#f0b323", "LB", "#f0b323"),          # Long Beach State
    61201: ("#00539f", "#ffd200", "UD", "#ffd200"),  # Delaware
    61202: ("#0067b1", W, "HU", W),                  # Hampton
    61203: ("#00337f", "#ffc72c", "H", "#ffc72c"),   # Hofstra
    61204: ("#002245", W, "M", W),                   # Monmouth
    61205: ("#c8102e", K, "N", W),                   # Northeastern
    61301: ("#002d62", "#c41230", "LU", W),          # Liberty
    61302: ("#0066cc", K, "MT", W),                  # Middle Tennessee
    61303: ("#861f41", W, "NM", W),                  # New Mexico State
    61304: ("#f47321", "#003366", "SH", "#003366"),  # Sam Houston
    61305: ("#041e42", "#ff8200", "UTEP", "#ff8200"),# UTEP
    61306: ("#c60c30", K, "WKU", W),                 # Western Kentucky
    61401: ("#006a4d", W, "CSU", W),                 # Cleveland State
    61402: ("#a5093e", "#002d72", "UDM", W),         # Detroit Mercy
    61403: ("#006f44", W, "GB", W),                  # Green Bay
    61404: ("#001e62", "#d50032", "UIC", W),         # UIC
    61405: (K, "#ffbd00", "UWM", "#ffbd00"),         # Milwaukee
    61406: (K, "#b59a57", "OU", "#b59a57"),          # Oakland
    61407: ("#14234b", "#a6192e", "RMU", W),         # Robert Morris
    61408: ("#00754a", "#cba052", "WSU", "#cba052"), # Wright State
    61501: ("#b31b1b", W, "C", W),                   # Cornell
    61502: ("#a51c30", K, "H", W),                   # Harvard
    61503: ("#990000", "#011f5b", "P", W),           # Penn
    61504: (K, "#e77500", "P", "#e77500"),           # Princeton
    61505: ("#00356b", W, "Y", W),                   # Yale
    61601: ("#6f2c3f", "#f2a900", "I", "#f2a900"),   # Iona
    61602: ("#00703c", W, "M", W),                   # Manhattan
    61603: ("#00205b", "#85754e", "MSM", W),         # Mount St. Mary's
    61604: ("#582c83", W, "N", W),                   # Niagara
    61605: ("#006b54", "#ffc72c", "S", "#ffc72c"),   # Siena
    61606: ("#0033a0", W, "SPU", W),                 # Saint Peter's
    61701: ("#041e42", "#a89968", "A", "#a89968"),   # Akron
    61702: ("#ba0c2f", W, "B", W),                   # Ball State
    61703: ("#005bbb", W, "UB", W),                  # Buffalo
    61704: ("#6a0032", "#ffc82e", "C", "#ffc82e"),   # Central Michigan
    61705: ("#002664", "#eaab00", "K", "#eaab00"),   # Kent State
    61706: ("#c3142d", W, "M", W),                   # Miami (OH)
    61707: ("#00694e", W, "O", W),                   # Ohio
    61708: ("#6c4023", "#b5a167", "W", "#b5a167"),   # Western Michigan
    61801: ("#2d2a83", "#ffd100", "CSU", "#ffd100"), # Coppin State
    61802: ("#003b71", "#f47920", "MSU", "#f47920"), # Morgan State
    61803: ("#004684", "#fdb927", "A&T", "#fdb927"), # North Carolina A&T
    61804: ("#880023", "#808285", "NCCU", W),        # North Carolina Central
    61805: ("#007a53", "#f1b82d", "NSU", "#f1b82d"), # Norfolk State
    61806: ("#841617", "#003e7e", "SC", W),          # South Carolina State
    61901: ("#002469", "#c8102e", "B", W),           # Belmont
    61902: ("#a50000", K, "BU", W),                  # Bradley
    61903: ("#004477", W, "D", W),                   # Drake
    61904: ("#00669a", W, "ISU", W),                 # Indiana State
    61905: ("#002144", "#ecac00", "MSU", "#ecac00"), # Murray State
    61906: ("#4b116f", "#ffcc00", "UNI", "#ffcc00"), # Northern Iowa
    61907: ("#720000", K, "SIU", W),                 # Southern Illinois
    61908: ("#613318", "#ffcc00", "V", "#ffcc00"),   # Valparaiso
    62001: ("#003087", "#8a8d8f", "AF", W),          # Air Force
    62002: ("#0033a0", "#d64309", "B", W),           # Boise State
    62003: ("#1e4d2b", "#c8c372", "CSU", "#c8c372"), # Colorado State
    62004: ("#db0032", "#002e6d", "FS", W),          # Fresno State
    62005: ("#ba0c2f", "#a7a8aa", "NM", W),          # New Mexico
    62006: ("#003366", "#807f84", "N", W),           # Nevada
    62007: ("#a6192e", K, "SD", W),                  # San Diego State
    62008: ("#cf0a2c", "#b1b3b3", "UNLV", W),        # UNLV
    62009: ("#0f2439", W, "U", W),                   # Utah State
    62010: ("#492f24", "#ffc425", "W", "#ffc425"),   # Wyoming
    62101: ("#1b49a2", W, "CC", W),                  # Central Connecticut
    62102: ("#002d5c", "#b2002c", "FDU", W),         # Fairleigh Dickinson
    62103: ("#00427f", "#ffc72c", "LIU", "#ffc72c"), # LIU
    62104: ("#00483a", W, "W", W),                   # Wagner
    62201: ("#004b83", "#a6a8aa", "EIU", W),         # Eastern Illinois
    62202: ("#005eb8", "#ffcf00", "MSU", "#ffcf00"), # Morehead State
    62203: ("#c8102e", K, "SE", W),                  # SEMO
    62301: ("#003865", "#e87722", "B", "#e87722"),   # Bucknell
    62302: ("#602d89", W, "HC", W),                  # Holy Cross
    62303: ("#910029", K, "L", W),                   # Lafayette
    62304: ("#653600", W, "L", W),                   # Lehigh
    62305: ("#00694e", "#a2aaad", "L", W),           # Loyola (MD)
    62306: ("#002f6c", "#c4122e", "AU", W),          # American
    62401: ("#9e1b32", "#828a8f", "A", W),           # Alabama
    62402: ("#9d2235", W, "A", W),                   # Arkansas
    62403: ("#e87722", "#0c2340", "AU", "#0c2340"),  # Auburn
    62404: ("#0021a5", "#fa4616", "UF", "#fa4616"),  # Florida
    62405: ("#ba0c2f", K, "G", W),                   # Georgia
    62406: ("#0033a0", W, "UK", W),                  # Kentucky
    62407: ("#461d7c", "#fdd023", "LSU", "#fdd023"), # LSU
    62408: (K, "#f1b82d", "M", "#f1b82d"),           # Missouri
    62409: ("#ce1126", "#14213d", "OM", W),          # Ole Miss
    62410: ("#5d1725", W, "M", W),                   # Mississippi State
    62411: ("#841617", W, "OU", W),                  # Oklahoma
    62412: ("#73000a", K, "C", W),                   # South Carolina
    62413: ("#ff8200", W, "T", W),                   # Tennessee
    62414: ("#bf5700", W, "T", W),                   # Texas
    62415: ("#500000", W, "ATM", W),                 # Texas A&M
    62416: (K, "#cfae70", "V", "#cfae70"),           # Vanderbilt
    62501: ("#00386b", "#e0aa0f", "C", "#e0aa0f"),   # Chattanooga
    62502: ("#041e42", "#ffc72c", "ETSU", "#ffc72c"),# East Tennessee State
    62503: ("#f76800", K, "M", K),                   # Mercer
    62504: ("#002f6c", "#c8102e", "S", W),           # Samford
    62505: (K, "#b5a36a", "W", "#b5a36a"),           # Wofford
    62601: ("#e31937", W, "L", W),                   # Lamar
    62602: ("#005ba6", "#ffd204", "M", "#ffd204"),   # McNeese
    62603: ("#4f2683", "#f78f1e", "NSU", "#f78f1e"), # Northwestern State
    62604: ("#3f2a56", W, "SFA", W),                 # Stephen F. Austin
    62605: ("#0067c5", "#007f3e", "CC", W),          # Texas A&M-Corpus Christi
    62701: ("#0a5640", "#ffc72a", "NDSU", "#ffc72a"),# North Dakota State
    62702: ("#002d62", "#c5b358", "ORU", "#c5b358"), # Oral Roberts
    62703: ("#0033a0", "#ffd100", "SDSU", "#ffd100"),# South Dakota State
    62704: ("#009a44", K, "UND", W),                 # North Dakota
    62705: ("#ad0000", K, "USD", W),                 # South Dakota
    62801: ("#ffcc00", K, "A", K),                   # Appalachian State
    62802: ("#006f71", "#a27752", "CC", W),          # Coastal Carolina
    62803: ("#0039a6", W, "GS", W),                  # Georgia State
    62804: ("#450084", "#cbb677", "JMU", "#cbb677"), # James Madison
    62805: ("#ce181e", K, "UL", W),                  # Louisiana
    62806: ("#003057", "#7c9fd0", "ODU", W),         # Old Dominion
    62807: ("#ffab00", K, "USM", K),                 # Southern Miss
    62808: ("#8a2432", "#b3b5b8", "T", W),           # Troy
    62809: ("#00205b", "#bf0d3e", "USA", W),         # South Alabama
    62901: (K, "#c99700", "ASU", "#c99700"),         # Alabama State
    62902: ("#46166b", "#e9a900", "A", "#e9a900"),   # Alcorn State
    62903: ("#f47321", "#00843d", "FAMU", W),        # Florida A&M
    62904: ("#002147", W, "JSU", W),                 # Jackson State
    62905: ("#00703c", "#e31837", "MV", W),          # Mississippi Valley State
    62906: ("#0055a5", "#ffc72c", "SU", "#ffc72c"),  # Southern
    62907: ("#860038", "#a7a9ac", "TSU", W),         # Texas Southern
    63001: ("#041e42", "#c8102e", "G", W),           # Gonzaga
    63002: ("#dc4405", K, "OS", W),                  # Oregon State
    63003: ("#f47920", K, "P", K),                   # Pacific
    63004: ("#00205c", "#f47920", "P", "#f47920"),   # Pepperdine
    63005: ("#002868", "#84bce8", "USD", W),         # San Diego
    63006: ("#06315b", "#d80024", "SMC", W),         # Saint Mary's (CA)
    63007: ("#981e32", "#5e6a71", "WSU", W),         # Washington State
}


def shoe(upper, toe, letters, lcol):
    size = LETTER[len(letters)]
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 256">'
            f'<g stroke="#000" stroke-width="12" stroke-linecap="round" stroke-linejoin="round">'
            f'<path d="{UPPER}" fill="{upper}"/><path d="{TOE}" fill="{toe}"/><path d="{SOLE}" fill="#fff"/>'
            f'<path d="{LACES}" fill="none" stroke-width="9"/></g>'
            f'<text x="104" y="{152 - round((64 - size) * 0.35)}" font-size="{size}" {FONT} fill="{lcol}">{escape(letters)}</text></svg>\n')


def main():
    raw = SEED.read_text()
    nl = "\r\n" if "\r\n" in raw else "\n"
    rows = list(csv.reader(io.StringIO(raw)))
    head = rows[0]
    i_id, i_league, i_abbr, i_name, i_svg = (head.index(c) for c in ("team_id", "league_id", "abbr", "name", "svg"))
    OUT.mkdir(exist_ok=True)
    seen, cards = set(), {"1": [], "6": []}
    for r in rows[1:]:
        if r[i_league] not in ("1", "6") or r[i_abbr] == "TBD":
            continue
        tid = int(r[i_id])
        assert tid in TEAMS, f"no style for {tid} {r[i_name]}"
        fname = f"{tid}_{re.sub(r'[^a-z0-9]+', '_', r[i_name].lower()).strip('_')}.svg"
        (OUT / fname).write_text(shoe(*TEAMS[tid]))
        r[i_svg] = fname
        seen.add(tid)
        cards[r[i_league]].append(f'<figure><img src="shoes/{fname}" alt=""><figcaption>{escape(r[i_name])}</figcaption></figure>')
    assert seen == set(TEAMS), f"styles with no team row: {set(TEAMS) - seen}"
    buf = io.StringIO()
    csv.writer(buf, lineterminator=nl).writerows(rows)
    SEED.write_text(buf.getvalue())
    (OUT.parent / "shoes.html").write_text(
        '<!DOCTYPE html><html><head><meta charset="utf-8"><title>Shoes</title><style>'
        'body{font-family:system-ui,sans-serif;margin:24px;background:#f4f4f5}'
        '.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(110px,1fr));gap:12px}'
        'figure{margin:0;text-align:center;font-size:12px}img{width:100%}</style></head><body>'
        f'<h1>NBA ({len(cards["1"])})</h1><div class="grid">{"".join(cards["1"])}</div>'
        f'<h1>College basketball ({len(cards["6"])})</h1><div class="grid">{"".join(cards["6"])}</div>'
        '</body></html>\n')
    print(f"{len(seen)} shoes written to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
