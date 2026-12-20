"""Build flat-colour MLB cap SVGs, in the style of build_helmets.py.

Run from the repo root: python3 icons/build_caps.py
Writes icons/caps/*.svg and fills the `svg` column of dbt/seeds/ball/team.csv for MLB teams.
Letters only where the team's logo itself shows letters, as with the helmets.
Colours read from a 30-cap MLB chart.
"""
import csv, io, re, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "icons" / "caps"
SEED = ROOT / "dbt" / "seeds" / "ball" / "team.csv"
FONT = 'font-family="Arial Black, Arial, Helvetica, sans-serif" font-weight="900" text-anchor="middle"'
W, K = "#ffffff", "#000000"

# Cap faces right: drawn facing left, then mirrored. The crown is one ellipse (forehead + back panel).
CAP_BACK = "M168 69A92 84 0 0 1 244 135C246 160 241 185 237 197L177 180C182 140 188 110 168 69Z"
CAP_FRONT = "M62 152A92 84 0 0 1 168 69C188 110 182 140 177 180C140 168 100 150 62 152Z"
CAP_BILL = "M62 152C100 150 140 168 182 184C165 200 148 214 128 212C100 210 82 182 54 178C40 180 22 192 18 184C14 174 40 160 62 152Z"
CAP_SEAMS = "M168 69C188 110 182 140 177 180M62 152C100 150 140 168 182 184"
CAP_LETTER = {1: 48, 2: 40, 3: 30}

MLB = {  # forehead, back, bill, letters, letter colour
    41101: (K, K, "#df4601", "O", "#df4601"),                  # Orioles: photo shows the bird
    41102: ("#0c2340", "#0c2340", "#0c2340", "B", "#bd3039"),  # Red Sox
    41103: ("#0c2340", "#0c2340", "#0c2340", "NY", W),         # Yankees
    41104: ("#0b3d2e", "#0b3d2e", "#0b3d2e", "TB", W),         # Rays: dark green as in photo
    41105: ("#134a8e", "#134a8e", "#134a8e", "J", W),          # Blue Jays: photo shows the jay
    41201: (K, K, K, "SOX", W),                                # White Sox
    41202: ("#4e2a1e", "#4e2a1e", "#4e2a1e", "C", "#e31937"),  # Guardians: brown as in photo
    41203: ("#0c2340", "#0c2340", "#fa4616", "D", "#fa4616"),  # Tigers
    41204: ("#0046ad", "#0046ad", "#0046ad", "KC", "#bd9b60"), # Royals
    41205: ("#2a1b6e", "#2a1b6e", "#d31145", "TC", W),         # Twins
    41301: ("#4a4a4f", "#4a4a4f", "#4a4a4f", "H", "#eb6e1f"),  # Astros: photo shows the star
    41302: ("#003263", "#003263", "#003263", "A", W),          # Angels
    41303: ("#003831", "#003831", "#003831", "A'S", "#efb21e"),# Athletics
    41304: ("#0c2c56", "#0c2c56", "#0c2c56", "S", "#00a3ad"),  # Mariners
    41305: ("#0047ab", "#0047ab", "#0047ab", "T", "#c0111f"),  # Rangers
    42401: ("#13274f", "#13274f", "#13274f", "A", "#ce1141"),  # Braves
    42402: ("#00a3ad", "#00a3ad", K, "M", K),                  # Marlins: old teal cap as in photo
    42403: ("#0047ab", "#0047ab", "#0047ab", "NY", "#ff5910"), # Mets
    42404: ("#6f1d2c", "#6f1d2c", "#6f1d2c", "P", W),          # Phillies
    42405: ("#14225a", "#14225a", "#ab0003", "W", "#ab0003"),  # Nationals
    42501: ("#0e3386", "#0e3386", "#cc3433", "C", "#cc3433"),  # Cubs
    42502: ("#c6011f", "#c6011f", "#c6011f", "C", W),          # Reds
    42503: ("#12284b", "#12284b", "#12284b", "M", "#ffc52f"),  # Brewers
    42504: (K, K, K, "P", "#fdb827"),                          # Pirates
    42505: ("#0c2340", "#0c2340", "#c41e3a", "STL", "#c41e3a"),# Cardinals
    42601: (K, K, K, "A", "#a71930"),                          # Diamondbacks
    42602: ("#33006f", "#33006f", "#33006f", "CR", "#c4ced4"), # Rockies
    42603: ("#005a9c", "#005a9c", "#005a9c", "LA", W),         # Dodgers
    42604: ("#4e3629", "#4e3629", "#4e3629", "SD", "#ff6b00"), # Padres
    42605: (K, K, K, "SF", "#fd5a1e"),                         # Giants
}

# Letter outline, as on the real logo, where the letter colour alone is too close to the crown.
CAP_OUTLINE = {41102: W, 41202: W, 41305: W, 42401: W, 42405: W, 42505: W, 42601: "#e3d4ad"}

def cap(tid, front, back, bill, letters, lcol):
    fill = lambda d, c: f'<path d="{d}" fill="{c}" stroke="{c}"/>'
    size = CAP_LETTER[len(letters)]
    ring = f' stroke="{CAP_OUTLINE[tid]}" stroke-width="6" stroke-linejoin="round" paint-order="stroke"' if tid in CAP_OUTLINE else ""
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 256">'
            f'<g transform="translate(256 -18) scale(-1 1)" stroke-width="8" stroke-linejoin="round">'
            f'{fill(CAP_BACK, back)}{fill(CAP_FRONT, front)}{fill(CAP_BILL, bill)}'
            f'<path d="{CAP_SEAMS}" fill="none" stroke="#000" stroke-opacity=".25" stroke-width="3" stroke-linecap="round"/></g>'
            f'<text x="140" y="{128 - round((48 - size) * 0.3)}" font-size="{size}" {FONT} fill="{lcol}"{ring}>{letters}</text></svg>\n')


def main():
    raw = SEED.read_text()
    nl = "\r\n" if "\r\n" in raw else "\n"
    rows = list(csv.reader(io.StringIO(raw)))
    head = rows[0]
    i_id, i_league, i_name, i_svg = (head.index(c) for c in ("team_id", "league_id", "name", "svg"))
    OUT.mkdir(exist_ok=True)
    seen = set()
    for r in rows[1:]:
        if r[i_league] != "4":
            continue
        tid = int(r[i_id])
        assert tid in MLB, f"no style for {tid} {r[i_name]}"
        fname = f"{tid}_{re.sub(r'[^a-z0-9]+', '_', r[i_name].lower()).strip('_')}.svg"
        (OUT / fname).write_text(cap(tid, *MLB[tid]))
        r[i_svg] = fname
        seen.add(tid)
    assert seen == set(MLB), f"styles with no team row: {set(MLB) - seen}"
    buf = io.StringIO()
    csv.writer(buf, lineterminator=nl).writerows(rows)
    SEED.write_text(buf.getvalue())
    print(f"{len(seen)} caps written to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
