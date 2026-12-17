"""Read TESS sector inventories as data and subdivide them into sky fields."""

if __name__ == "__main__":
    from cat1.archival.adapters.tess_index import main

    raise SystemExit(main())

import argparse
import csv
import json
import math
from pathlib import Path
import re
import shlex

from . import tess
from .. import schema as s

MARGIN_DEG = 2 / 60
# Fixed, public, unmeasured crowding strata. They do not depend on the Gaia roster.
PILOT_FIELDS = (("sparse", 2, 16, -55), ("typical", 1, 311, -41), ("crowded", 7, 124, -20))


def field(ra, dec):
    if not s.position(ra, dec):
        raise ValueError("Invalid TESS catalogue sky position")
    return int(ra), min(89, math.floor(dec))


def in_field(ra, dec, x, y, margin=MARGIN_DEG):
    # Longitude padding uses the maximum latitude of the padded strip.
    if not y - margin <= dec <= y + 1 + margin:
        return False
    max_lat = min(90, max(abs(y - margin), abs(y + 1 + margin)))
    pad = min(180.0, margin / max(1e-12, math.cos(math.radians(max_lat))))
    return abs((ra - (x + .5) + 180) % 360 - 180) <= .5 + pad


def catalog(lines, product, keep=lambda ra, dec: True):
    reader = csv.DictReader(lines)
    if reader.fieldnames is None:
        raise ValueError("Missing sector target-list header")
    reader.fieldnames = [name.lstrip("# ").strip().upper() for name in reader.fieldnames]
    key = "GAIADR3_ID" if product == "tglc" else "TIC_ID"
    if len(set(reader.fieldnames)) != len(reader.fieldnames) or not {key, "RA", "DEC"} <= set(reader.fieldnames):
        raise ValueError("Unknown MAST sector target-list schema")
    for row in reader:
        ra, dec = float(row["RA"]), float(row["DEC"])
        field(ra, dec)
        if keep(ra, dec):
            yield tess.exact_id(row[key]), ra, dec


def bulk_products(lines, product, sector):
    """Extract keys from MAST's cURL lists. No shell is ever invoked."""
    for line in lines:
        if line.lstrip().startswith("#") or not line.strip():
            continue
        parts = shlex.split(line)
        if not parts or parts[0] != "curl":
            raise ValueError("Unexpected line in MAST bulk download list")
        # Mission uses direct URLs or a MAST:TESS URI. HLSP lists carry
        # mast:HLSP/... and a local relative path. Parse the source, not output.
        source = parts[-1]
        if product == "spoc-2min":
            markers = ("mast:TESS/product/",
                       "https://mast.stsci.edu/api/v0.1/Download/file?uri=mast:TESS/product/",
                       "https://mast.stsci.edu/api/v0.1/Download/file/?uri=mast:TESS/product/")
            if source.startswith(tess.PUBLIC + tess.PREFIX[product]):
                key = source.removeprefix(tess.PUBLIC)
            else:
                marker = next((p for p in markers if source.startswith(p)), None)
                if marker is not None:
                    name = source.removeprefix(marker)
                    m = re.fullmatch(tess.PATTERNS[product].replace(".fits", r"\.fits"), name)
                    if not m:
                        raise ValueError("Unexpected mission light curve name in bulk list")
                    tid = m["id"]
                    key = f"{tess.PREFIX[product]}s{m['sector']}/" + "/".join(
                        tid[i:i+4] for i in range(0, 16, 4)) + "/" + name
                elif source.startswith("https://archive.stsci.edu/missions/tess/tid/"):
                    key = "tess/public/" + source.removeprefix("https://archive.stsci.edu/missions/tess/")
                else:
                    raise ValueError("Unknown mission bulk manifest path")
        else:
            marker = f"mast:HLSP/{product}/"
            if not source.startswith(("https://mast.stsci.edu/api/v0.1/Download/file/?uri=",
                                       "https://mast.stsci.edu/api/v0.1/Download/file?uri=")) or marker not in source:
                raise ValueError("Unknown HLSP bulk manifest path")
            key = tess.PREFIX[product] + source.split(marker, 1)[1]
        asset = tess.Product.parse(product, key)
        if asset.sector != sector:
            raise ValueError("Bulk manifest contains a different TESS sector")
        yield asset


def indexed(lines, positions, product, sector):
    """Join manifest and catalogue in memory. An omitted TIC has unknown position."""
    for asset in bulk_products(lines, product, sector):
        if asset.object_id in positions:
            yield asset, *positions[asset.object_id]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("product", choices=tess.PRODUCTS)
    parser.add_argument("sector", type=int)
    parser.add_argument("ra_floor", type=int)
    parser.add_argument("dec_floor", type=int)
    parser.add_argument("catalog", type=Path)
    parser.add_argument("bulk_script", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args(argv)
    if not (args.sector > 0 and 0 <= args.ra_floor < 360 and -90 <= args.dec_floor < 90):
        parser.error("invalid sector or field")
    positions = {}
    with args.catalog.open(encoding="utf-8-sig", newline="") as src:
        for oid, ra, dec in catalog(src, args.product, lambda ra, dec: (
                in_field(ra, dec, args.ra_floor, args.dec_floor))):
            position = (ra, dec)
            if positions.setdefault(oid, position) != position:
                raise ValueError("Conflicting catalogue positions for one object")
    with args.bulk_script.open(encoding="utf-8-sig") as src:
        rows = [dict(product=asset.product, key=asset.key, ra=ra, dec=dec)
                for asset, ra, dec in indexed(src, positions, args.product, args.sector)]
    with args.out.open("x", encoding="utf-8") as dst:
        json.dump(rows, dst, indent=2)
        dst.write("\n")
