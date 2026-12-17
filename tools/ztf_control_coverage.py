"""Count controls with ZTF DR24 data in our staged HATS copy (research/ztfinj1_report.md section 1.3, r668 L1).

Rewritten in job ztfr668 from the report's method description; the original ztfinj1 box scripts
(ztf_count.py, ctl_pos.py, membership.py) are gone from the box. Stages per star, each a subset of the last:
1. in a staged partition: level-12 nested HEALPix of the Gaia source ID (source_id >> 35) shifted to each staged order;
2. matched: a ZTF g (filterid 1) or r (2) object within ztf.MATCH_RADIUS of the Gaia position (counting only, no
   proper-motion propagation);
3. usable: at least one epoch the reader marks good (ztf.epochs) with HMJD in the DR4 span [2014-07-25, 2020-01-21) UTC
   (docs/LITERATURE_TRUTH.md:25-26, cat1/gaia_spice.py DR4_SPAN_*; HMJD vs UTC calendar differ by minutes, counting only).

The CLI recomputes stage 1 from a control roster and a partition listing (read-only inputs on the box); stages 2 and 3
need Gaia positions and light curves and are computed by ``star_stages`` from rows the caller has read.
Usage: python -B tools/ztf_control_coverage.py CONTROLS.parquet PARTITIONS.txt
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.ztf_control_coverage import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
import json
import math
import re

import pyarrow.parquet as pq

from cat1.archival.adapters import ztf

HEALPIX_ORDER = 12  # Gaia source ID convention: source_id // 2**35 is the level-12 nested HEALPix index.
# DR4 span as MJD (UTC calendar dates 2014-07-25 and 2020-01-21 at 00:00, docs/LITERATURE_TRUTH.md:25-26).
DR4_MJD = (56863.0, 58869.0)
PARTITION = re.compile(r"Norder=(\d+)/Dir=\d+/Npix=(\d+)/")


def staged_partitions(lines):
    """(order, pixel) pairs from a listing of the staged HATS partition files."""
    found = {(int(m.group(1)), int(m.group(2))) for m in map(PARTITION.search, lines) if m}
    if not found:
        raise ValueError("No HATS partition in the listing")
    return found


def in_staged(source_id, staged):
    pixel = int(source_id) >> 35
    return any((order, pixel >> 2 * (HEALPIX_ORDER - order)) in staged for order in {o for o, _ in staged})


def separation_arcsec(ra1, dec1, ra2, dec2):
    a1, d1, a2, d2 = map(math.radians, (ra1, dec1, ra2, dec2))
    h = math.sin((d2 - d1) / 2) ** 2 + math.cos(d1) * math.cos(d2) * math.sin((a2 - a1) / 2) ** 2
    return math.degrees(2 * math.asin(min(1.0, math.sqrt(h)))) * 3600


def star_stages(ra, dec, ztf_rows):
    """(matched, usable bands) of one star from the native ZTF rows of its partition."""
    matched, usable = False, set()
    for row in ztf_rows:
        if row["filterid"] not in (1, 2):
            continue
        position = ztf.object_position(row)
        if position is None or separation_arcsec(ra, dec, *position) > ztf.MATCH_RADIUS:
            continue
        matched = True
        if any(good and DR4_MJD[0] <= t < DR4_MJD[1] for t, _, _, _, good in ztf.epochs(row)):
            usable.add(ztf.BANDS[row["filterid"]])
    return matched, usable


def tabulate(records):
    """Per (kind, magnitude_bin) and total counts; records carry kind, magnitude_bin, in_partition and optionally
    matched and usable (set of bands). A stage that was not computed for any record stays None."""
    cells = defaultdict(lambda: dict(stars=0, in_partition=0, matched=0, usable=0, usable_g=0, usable_r=0))
    has_match = all("matched" in r for r in records)
    for r in records:
        for key in ((r["kind"], r["magnitude_bin"]), ("all", None)):
            cell = cells[key]
            cell["stars"] += 1
            cell["in_partition"] += bool(r["in_partition"])
            if has_match:
                cell["matched"] += bool(r["matched"])
                cell["usable"] += bool(r["usable"])
                cell["usable_g"] += "g" in r["usable"]
                cell["usable_r"] += "r" in r["usable"]
    if not has_match:
        for cell in cells.values():
            cell.update(matched=None, usable=None, usable_g=None, usable_r=None)
    strata = [cell for key, cell in cells.items() if key[0] != "all"]
    largest = None if not has_match else max(cell["usable"] for cell in strata)
    return dict(cells), largest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("controls")
    parser.add_argument("partitions")
    args = parser.parse_args(argv)
    with open(args.partitions, encoding="utf-8") as stream:
        staged = staged_partitions(stream)
    roster = pq.read_table(args.controls, columns=["kind", "source_id", "magnitude_bin"]).to_pylist()
    records = [dict(r, in_partition=in_staged(r["source_id"], staged)) for r in roster]
    cells, _ = tabulate(records)
    for (kind, mag_bin), cell in sorted(cells.items(), key=lambda kv: (kv[0][0], kv[0][1] if kv[0][1] is not None else -1)):
        print(json.dumps(dict(kind=kind, magnitude_bin=mag_bin, **cell)))
    return 0
