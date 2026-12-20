"""Rasterise team SVGs into the iOS asset catalog as team_<team_id> image sets.

Reads the `svg` column of dbt/seeds/ball/team.csv (read only), finds each file under icons/*/,
and writes ios/unitleagueios/Assets.xcassets/Teams/team_<id>.imageset/. Needs `brew install librsvg`.
iOS can't render these SVGs natively (masks, <text>), hence PNGs. Rerun after changing any icon.
"""
import csv
import json
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEED = ROOT / "dbt/seeds/ball/team.csv"
ICONS = ROOT / "icons"
OUT = ROOT / "ios/unitleagueios/Assets.xcassets/Teams"
PX = 144  # 48pt at 3x, the largest size the app shows

INFO = {"info": {"author": "xcode", "version": 1}}


def main():
    files = {p.name: p for p in ICONS.glob("*/*.svg")}
    if OUT.exists():
        shutil.rmtree(OUT)  # generated folder: drop icons for teams that lost theirs
    OUT.mkdir(parents=True)
    (OUT / "Contents.json").write_text(json.dumps({**INFO, "properties": {"provides-namespace": False}}, indent=2))
    written, missing = 0, []
    for r in csv.DictReader(SEED.open()):
        name = r.get("svg")
        if not name:
            continue
        if name not in files:
            missing.append(name)
            continue
        asset = f"team_{r['team_id']}"
        d = OUT / f"{asset}.imageset"
        d.mkdir()
        subprocess.run(["rsvg-convert", "-w", str(PX), "-h", str(PX), "-o", d / f"{asset}.png", files[name]], check=True)
        (d / "Contents.json").write_text(json.dumps(
            {"images": [{"filename": f"{asset}.png", "idiom": "universal", "scale": "3x"}], **INFO}, indent=2))
        written += 1
    print(f"{written} team icons written to {OUT.relative_to(ROOT)}")
    if missing:
        print(f"{len(missing)} svg files not found: {', '.join(missing)}")


if __name__ == "__main__":
    main()
