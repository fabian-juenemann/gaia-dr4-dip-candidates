"""Leak scan over blind AI packets; the MRRUN commands refuse to start on any hit (job mrprep, hard rule).

Scans every packet file (CSV, JSON, PNG text and metadata chunks) and every file and folder name for:
Gaia source IDs and transit IDs of the private key, any other Gaia-like integer, the item's RA and Dec,
object or catalogue names, tier, score, cohort and item-type words. Rendered pixel text inside the PNG
image data is not read (no OCR); panels are drawn from blinded rows only (cat1/ai_items.py draw_panel).

``python -B -m cat1.packet_leaks --packets DIR --key DIR`` prints every hit and exits 1 on any hit.
"""

if __name__ == "__main__":
    from cat1.packet_leaks import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
import math
from pathlib import Path
import re
import zlib

import pyarrow.parquet as pq

from . import ai_items

SURVEY_FILE = "survey.csv"
ALLOWED_FILES = frozenset({*ai_items.PACKET_FILES, SURVEY_FILE})
TEXT_CHUNKS = {b"tEXt", b"zTXt", b"iTXt"}
# Exact lower-case word tokens that name a tier, score, cohort or item type, or an identifying column.
# Schema names such as scan_angle_deg or n_candidates are single tokens and do not match.
FORBIDDEN_WORDS = {
    "tier": {"tier", "tiers", "tier_a", "tier_b", "tier_c", "tier_a_complete", "tier_a_partial", "gold", "silver",
             "single_event_unconfirmed", "unclassified", "not_a_dip", "candidate_class", "stratum", "strata"},
    "score": {"score", "scores", "probability", "classifier", "verdict", "likely_real", "artefact", "artifact",
              "ai_review_passed", "gaiafm", "rank"},
    "cohort": {"cohort", "cohorts", "control", "controls", "positive", "negative", "candidate", "candidates",
               "truth", "label", "synthetic"},
    "item_type": {"item_type", "colour", "color", "scan_angle", "inject", "injected", "injection"},
    "identifier_field": {"source_id", "transit_id", "ra", "dec", "ra_deg", "dec_deg", "designation",
                         "solution_id"},
}
WORD = re.compile(rb"[A-Za-z][A-Za-z0-9_]*")
NAME = re.compile(
    rb"(?i)\bGaia[ _]?(?:DR[0-9]|EDR3)\b|\b(?:TYC|HIP|HD|KIC|TIC|EPIC|UCAC4?|2MASS[ _]?J?|WISEA?[ _]?J|SDSS[ _]?J"
    rb"|ZTF[ _]?J|ATLAS[ _]?J|ASASSN-V|ASAS[ _]?J|PS1|OGLE)[ _-]?[0-9+-]|\bV\*|\bSIMBAD\b|\bdipper\b")
# A Gaia source or transit ID has 17 to 19 digits; no packet value has an integer part this long.
GAIA_LIKE = re.compile(rb"(?<![0-9.eE+-])[0-9]{16,19}(?![0-9])")
NUMBER = re.compile(rb"-?[0-9]+\.([0-9]+)")
# Smallest number of printed decimals at which a value counts as a coordinate leak. technical: below 4
# decimals (0.36 arcsec at 1e-4 deg) a value does not locate one star; the check only ever refuses a run.
MIN_COORD_DECIMALS = 4


def words_in_schema():
    allowed = set()
    for name in (*ai_items.TRANSIT_SCHEMA.names, *SURVEY_COLUMNS):
        allowed.add(name.lower())
    return allowed


SURVEY_COLUMNS = ("survey", "band", "time_tcb", "mag", "flux", "flux_unit", "error", "quality_ok")


def read_key(key_dir):
    key_dir = Path(key_dir)
    key = pq.read_table(key_dir / "key.parquet", columns=["item_id", "source_id", "transit_ids"]).to_pylist()
    positions_path = key_dir / "positions.parquet"
    if not positions_path.is_file():
        raise ValueError("Missing ai_items_key/positions.parquet: the leak scan needs every item's RA and Dec")
    positions = {row["item_id"]: row for row in pq.read_table(positions_path).to_pylist()}
    if positions.keys() != {row["item_id"] for row in key}:
        raise ValueError("positions.parquet does not cover exactly the items of the private key")
    return key, positions


def coordinate_strings(value):
    """Printed forms of a coordinate at 4 to 15 decimals, rounded and truncated."""
    if value is None or not math.isfinite(value):
        return set()
    forms = set()
    for decimals in range(MIN_COORD_DECIMALS, 16):
        forms.add(f"{value:.{decimals}f}".encode("ascii"))
        scale = 10 ** decimals
        forms.add(f"{math.trunc(value * scale) / scale:.{decimals}f}".encode("ascii"))
    return forms


def png_parts(raw):
    """Return (non-image chunk payloads, problems) of a PNG; text chunks are decompressed when possible."""
    parts, problems, cursor = [], [], len(ai_items.PNG_SIGNATURE)
    if not raw.startswith(ai_items.PNG_SIGNATURE):
        return [raw], ["not a PNG"]
    while cursor + 12 <= len(raw):
        length = int.from_bytes(raw[cursor:cursor + 4], "big")
        kind = raw[cursor + 4:cursor + 8]
        payload = raw[cursor + 8:cursor + 8 + length]
        cursor += length + 12
        if kind == b"IDAT":
            continue
        if kind not in ai_items.PNG_CHUNKS:
            problems.append(f"PNG chunk {kind.decode('latin-1')!r} outside the image-only set")
        if kind == b"zTXt" and b"\0" in payload:
            name, _, data = payload.partition(b"\0")
            try:
                payload = name + b" " + zlib.decompress(data[1:])
            except zlib.error:
                pass
        parts.append(payload.replace(b"\0", b" "))
        if kind == b"IEND":
            break
    if cursor < len(raw):
        parts.append(raw[cursor:])
        problems.append("bytes after the PNG end chunk")
    return parts, problems


def scan_ids(raw, where, ids, hits):
    for length, values in ids.items():
        for run in re.finditer(rb"[0-9]{%d,}" % length, raw):
            digits = run[0]
            for start in range(len(digits) - length + 1):
                if digits[start:start + length] in values:
                    hits.append(dict(cls=values[digits[start:start + length]], path=where,
                                     detail=digits[start:start + length].decode("ascii")))


def scan_bytes(raw, where, ids, coords, allowed, hits):
    for match in GAIA_LIKE.finditer(raw):
        hits.append(dict(cls="gaia_like_id", path=where, detail=match[0].decode("ascii")))
    scan_ids(raw, where, ids, hits)
    for match in NUMBER.finditer(raw):
        if len(match[1]) >= MIN_COORD_DECIMALS:
            token = match[0].lstrip(b"-")
            for cls, forms in coords:
                if token in forms:
                    hits.append(dict(cls=cls, path=where, detail=match[0].decode("ascii")))
    for match in NAME.finditer(raw):
        hits.append(dict(cls="name", path=where, detail=match[0].decode("latin-1")))
    for match in WORD.finditer(raw):
        token = match[0].decode("ascii").lower()
        if token in allowed:
            continue
        for cls, words in FORBIDDEN_WORDS.items():
            if token in words:
                hits.append(dict(cls=cls, path=where, detail=token))


def scan(packets, key_dir):
    """Return every leak hit as dict(cls, path, detail). An empty list means clean."""
    packets = Path(packets)
    key, positions = read_key(key_dir)
    allowed = words_in_schema()
    hits = []
    all_ids = defaultdict(dict)
    for row in key:
        for cls, values in (("source_id", [row["source_id"]]), ("transit_id", row["transit_ids"] or [])):
            for value in values:
                digits = str(ai_items.identifier(value)).encode("ascii")
                all_ids[len(digits)][digits] = cls
    if not packets.is_dir() or packets.is_symlink():
        return [dict(cls="structure", path=str(packets), detail="packets must be a regular directory")]
    folders = sorted(packets.iterdir())
    if {folder.name for folder in folders} != positions.keys():
        hits.append(dict(cls="structure", path=str(packets), detail="packet folders differ from the private key"))
    for folder in folders:
        name = folder.name.encode("utf-8", "surrogateescape")
        if not ai_items.CODE_PATTERN.fullmatch(folder.name):
            hits.append(dict(cls="file_name", path=folder.name, detail="folder name is not a packet code"))
        scan_bytes(name, folder.name, all_ids, (), set(), hits)
        if not folder.is_dir() or folder.is_symlink():
            hits.append(dict(cls="structure", path=folder.name, detail="not a regular folder"))
            continue
        position = positions.get(folder.name, {})
        coords = [(cls, coordinate_strings(position.get(cls))) for cls in ("ra", "dec")]
        coords = [(cls, {form.lstrip(b"-") for form in forms}) for cls, forms in coords]
        for path in sorted(folder.iterdir()):
            where = f"{folder.name}/{path.name}"
            if path.name not in ALLOWED_FILES:
                hits.append(dict(cls="file_name", path=where, detail="file name outside the packet file set"))
            scan_bytes(path.name.encode("utf-8", "surrogateescape"), where, all_ids, coords, set(), hits)
            if path.is_symlink() or not path.is_file():
                hits.append(dict(cls="structure", path=where, detail="not a regular file"))
                continue
            raw = path.read_bytes()
            if path.suffix.lower() == ".png":
                parts, problems = png_parts(raw)
                hits.extend(dict(cls="png_metadata", path=where, detail=problem) for problem in problems)
                for part in parts:
                    scan_bytes(part, where, all_ids, coords, allowed, hits)
                # Key IDs over the full raw bytes too, as the earlier packet check did.
                scan_ids(raw, where, all_ids, hits)
            else:
                scan_bytes(raw, where, all_ids, coords, allowed, hits)
    return hits


def require_clean(packets, key_dir):
    hits = scan(packets, key_dir)
    if hits:
        shown = "; ".join(f"{hit['cls']} in {hit['path']}: {hit['detail']}" for hit in hits[:20])
        raise ValueError(f"Leak scan found {len(hits)} hit(s); the run refuses to start. {shown}")
    return dict(packets=len(list(Path(packets).iterdir())), hits=0)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--packets", type=Path, required=True)
    parser.add_argument("--key", type=Path, required=True)
    args = parser.parse_args(argv)
    hits = scan(args.packets, args.key)
    for hit in hits:
        print(f"LEAK {hit['cls']} {hit['path']} {hit['detail']}")
    print(f"leak scan: {len(hits)} hit(s)")
    return 1 if hits else 0
