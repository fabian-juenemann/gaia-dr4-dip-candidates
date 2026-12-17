"""Cross-match the pinned competitor snapshots locally. Archive members are data only."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.crossmatch_competitors import main

    raise SystemExit(main())

import argparse
from collections.abc import Callable
import csv
from dataclasses import dataclass
import hashlib
import io
import lzma
import math
from pathlib import Path, PurePosixPath, PureWindowsPath
import re
import shlex
import stat
import sys
import zipfile
import zlib

from astropy.coordinates import angular_separation
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1.config import CANDIDATE_COUNT
from tools.backup_manifest import open_regular


RADIUS_ARCSEC = 1.0
RADIUS_DEG = RADIUS_ARCSEC / 3600
RADIUS_RAD = np.deg2rad(RADIUS_DEG)
INT64_MAX = np.iinfo(np.int64).max
FLAGS = ("in_fixed", "in_v21", "in_v1_delta")
RUN_COLUMNS = ("source_id", *FLAGS, "ra", "dec", "esa_ra", "esa_dec")
# Run-list and seed-roster check counts: 46,337 total (CANDIDATE_COUNT in_fixed, 41,722 in_v21, 3,437 in_v1_delta).
EXPECTED_RUN_COUNTS = (46337, CANDIDATE_COUNT, 41722, 3437)
MAX_TEXT_BYTES = 16 * 1024 * 1024
MAX_RECEIPT_BYTES = 1024 * 1024
DECIMAL = r"[+-]?[0-9]+(?:\.[0-9]*)?(?:[eE][+-]?[0-9]+)?"
EVENT_TIME_COLUMN = re.compile(
    r"(?:^|[_.])(?:times?|epochs?|obmt|bjd|mjd|jd|t_(?:start|peak|end))(?:$|[_.])",
    re.IGNORECASE,
)


class InputError(ValueError):
    """The input cannot support a comparison count."""


def source_id(value):
    """Parse only positive, exact signed int64 identifiers."""
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value.strip()):
        number = int(value)
    elif isinstance(value, (int, np.integer)) and not isinstance(value, (bool, np.bool_)):
        number = int(value)
    else:
        raise InputError("source_id must be an exact decimal integer")
    if not 0 < number <= INT64_MAX:
        raise InputError("source_id outside positive int64 range")
    return np.int64(number)


def decimal_float(value):
    if isinstance(value, str):
        valid = re.fullmatch(DECIMAL, value) is not None
    else:
        valid = isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(
            value, (bool, np.bool_))
    if not valid:
        raise ValueError("expected an ASCII decimal or numeric scalar")
    return float(value)


def coordinates(ra, dec):
    if (ra is None or ra == "") and (dec is None or dec == ""):
        return None
    try:
        pair = decimal_float(ra), decimal_float(dec)
    except (TypeError, ValueError) as exc:
        raise InputError("invalid or incomplete RA/Dec pair") from exc
    except OverflowError as exc:
        raise InputError("nonfinite or out-of-range RA/Dec") from exc
    if not (0 <= pair[0] < 360 and -90 <= pair[1] <= 90):
        raise InputError("nonfinite or out-of-range RA/Dec")
    return pair


@dataclass(frozen=True)
class Object:
    sid: np.int64 | None
    position: tuple[float, float] | None
    origin: str
    role: str | None = None
    position_note: str | None = None


def read_limited(root, relative, limit, kind):
    with open_regular(root, relative.as_posix()) as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise InputError(f"{kind} exceeds reader limit")
    return data


def receipt_entry(text, name):
    entries = [parts for line in text.splitlines()
               if (parts := line.split()) and PurePosixPath(parts[0]).name == name]
    if len(entries) != 1:
        raise InputError("missing or ambiguous receipt entry")
    key, *tokens = entries[0]
    fields = {}
    for token in tokens:
        field, sep, value = token.partition("=")
        if not sep or not field or field in fields:
            raise InputError("malformed receipt fields")
        fields[field] = value
    return key, fields


@dataclass(frozen=True)
class File:
    path: str
    member: str | None = None
    receipt_name: str | None = None

    @property
    def label(self):
        return f"{self.path}!{self.member}" if self.member else self.path

    @property
    def receipt_path(self):
        parent = Path(self.path).parent
        if parent.name == "retry":
            return parent / f"receipt_{parent.parent.name[1:]}.txt"
        return parent / "receipt.txt"

    @property
    def receipt_key(self):
        return self.receipt_name or Path(self.path).name.removeprefix("file__")

    def original_mismatch(self, root):
        """Return the original receipt only if it explicitly records this MD5 failure."""
        original = self.receipt_path.parent.parent / "receipt.txt"
        try:
            text = read_limited(root, original, MAX_RECEIPT_BYTES, "receipt").decode("utf-8")
            key, fields = receipt_entry(text, self.receipt_key)
            expected = re.fullmatch(r"md5:([0-9a-f]{32})", fields.get("zenodo", ""))
            observed = fields.get("md5")
            markers = [line.split() for line in text.splitlines()]
            if (expected is not None and observed is not None and observed != expected[1]
                    and (not observed or re.fullmatch(r"[0-9a-f]{32}", observed))
                    and markers.count(["MD5_MISMATCH", key]) == 1):
                return original
        except (OSError, ValueError):
            pass
        return None

    def read_verified_bytes(self, root):
        """Read and verify the receipt-backed file bytes (archive or plain file)."""
        try:
            receipt = read_limited(root, self.receipt_path, MAX_RECEIPT_BYTES, "receipt")
            _, fields = receipt_entry(receipt.decode("utf-8"), self.receipt_key)
            kind = "text file" if self.member is None else "archive"
            payload = read_limited(root, Path(self.path), MAX_TEXT_BYTES, kind)
            self._verify(payload, fields)
            return payload
        except (OSError, EOFError, ValueError) as exc:
            raise InputError(f"{self.label}: {exc}") from exc

    def read(self, root):
        try:
            payload = self.read_verified_bytes(root)
            if self.member is None:
                return payload.decode("utf-8-sig")
            # Parse the verified bytes, and never write any archive member to disk.
            with zipfile.ZipFile(io.BytesIO(payload)) as archive:
                matches = [info for info in archive.infolist() if info.filename == self.member]
                if len(matches) != 1:
                    raise InputError("archive member missing or duplicated")
                info = matches[0]
                parts = PurePosixPath(info.filename)
                mode = stat.S_IFMT(info.external_attr >> 16)
                if (parts.is_absolute() or PureWindowsPath(info.filename).drive
                        or ".." in parts.parts or "\\" in info.filename
                        or info.orig_filename != info.filename
                        or info.is_dir() or mode not in (0, stat.S_IFREG)
                        or info.file_size > MAX_TEXT_BYTES):
                    raise InputError("unsafe or oversized archive member")
                if info.flag_bits & 1:
                    raise InputError("encrypted archive member")
                with archive.open(info) as member:
                    data = member.read(MAX_TEXT_BYTES + 1)
                    if len(data) > MAX_TEXT_BYTES:
                        raise InputError("archive member exceeds reader limit")
                    return data.decode("utf-8-sig")
        except InputError:
            raise
        except (OSError, EOFError, ValueError, zipfile.BadZipFile, zipfile.LargeZipFile, RuntimeError,
                zlib.error, lzma.LZMAError) as exc:
            raise InputError(f"{self.label}: {exc}") from exc

    @staticmethod
    def _verify(payload, fields):
        if "http" in fields and fields["http"] != "200":
            raise InputError(f"receipt records HTTP {fields['http']}")
        if "zenodo" in fields:
            algorithm, prefix = "md5", "md5:"
            expected = fields["zenodo"].removeprefix(prefix)
            if fields["zenodo"] != prefix + expected or fields.get("md5") != expected:
                raise InputError("Zenodo checksum was not verified at retrieval")
        else:
            algorithm, expected = "sha256", fields.get("sha256", "")
        if not re.fullmatch(r"[0-9a-f]{%d}" % (32 if algorithm == "md5" else 64), expected):
            raise InputError("invalid receipt checksum")
        if fields.get("size") != str(len(payload)):
            raise InputError("file size differs from receipt")
        if hashlib.new(algorithm, payload, usedforsecurity=False).hexdigest() != expected:
            raise InputError("file checksum differs from receipt")


def csv_objects(text, label, *, id_col="source_id", pos_cols=("ra", "dec"),
                select_col=None, select=None, allowed=None):
    """Parse CSV without type inference and fail the whole list on any malformed row."""
    records = []
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    try:
        header = next(reader, [])
        required = ([id_col] if id_col else []) + list(pos_cols or ())
        if not required:
            raise InputError("no identifier or coordinate columns configured")
        if select_col:
            required.append(select_col)
        if set(required).difference(header) or len(set(header)) != len(header):
            raise InputError("missing required or duplicate CSV columns")
        if not all(name.strip() for name in header):
            raise InputError("empty CSV column name")
        had_rows = False
        for row in reader:
            if len(row) != len(header):
                raise InputError("wrong number of CSV fields")
            had_rows = True
            fields = dict(zip(header, row))
            sid = source_id(fields[id_col]) if id_col and fields[id_col].strip() else None
            pos = coordinates(*(fields[col] for col in pos_cols)) if pos_cols else None
            if sid is None and (pos is None or id_col and fields[id_col] != ""):
                raise InputError("row lacks usable identifier and coordinates")
            if select_col:
                value = fields[select_col]
                if allowed is not None and value not in allowed:
                    raise InputError(f"unrecognized {select_col} value")
                if not select(value):
                    continue
            records.append(Object(sid, pos, f"{label}:{reader.line_num}"))
        if not had_rows:
            raise InputError("no data rows")
    except (csv.Error, InputError) as exc:
        raise InputError(f"{label}:{max(1, reader.line_num)}: {exc}") from exc
    return records


def csv_file(root, file, **kwargs):
    return csv_objects(file.read(root), file.label, **kwargs)


@dataclass(frozen=True)
class RunList:
    path: Path
    raw_rows: int
    flags: dict
    positions: dict
    esa_count: int
    event_time_columns: tuple[str, ...] = ()

    @property
    def counts(self):
        return (len(self.flags), *(sum(flags[i] for flags in self.flags.values())
                                   for i in range(len(FLAGS))))


def read_runlist(path):
    path = Path(path)
    try:
        with open_regular(path.parent, path.name) as stream:
            parquet = pq.ParquetFile(stream)
            columns = dict.fromkeys((*parquet.schema_arrow.names, *(
                parquet.schema.column(i).path for i in range(len(parquet.schema)))))
            event_times = tuple(name for name in columns if EVENT_TIME_COLUMN.search(name))
            table = parquet.read(columns=list(RUN_COLUMNS))
        if table.schema.field("source_id").type != pa.int64():
            raise InputError("Parquet source_id must be signed int64")
        for flag in FLAGS:
            if table.schema.field(flag).type != pa.bool_() or table[flag].null_count:
                raise InputError(f"{flag} must be a non-null boolean")
        if not table.num_rows:
            raise InputError("empty run list")
        flags, esa, legacy = {}, {}, {}
        for sid, *values in zip(*(table[col].to_pylist() for col in RUN_COLUMNS)):
            sid = source_id(sid)
            membership = tuple(values[:len(FLAGS)])
            if not any(membership) or flags.setdefault(sid, membership) != membership:
                raise InputError("missing or contradictory cohort flags for one source")
            old = coordinates(*values[3:5])
            new = coordinates(*values[5:7])
            if new is not None:
                if not membership[0] or esa.setdefault(sid, new) != new:
                    raise InputError("unexpected or contradictory ESA coordinates")
            if old is not None:
                first = legacy.setdefault(sid, old)
                if old != first and angular_separation(*np.deg2rad((*old, *first))) > RADIUS_RAD:
                    raise InputError("duplicate legacy positions disagree by more than match radius")
        return RunList(path, table.num_rows, flags, legacy | esa, len(esa), event_times)
    except (OSError, ValueError, KeyError) as exc:
        raise InputError(f"{path.name}: {exc}") from exc


class PositionIndex:
    def __init__(self, positions):
        ordered = sorted(positions, key=lambda item: (item[1][1], item[0]))
        self.ids = np.array([sid for sid, _ in ordered], dtype=np.int64)
        radeg, self.decdeg = np.array([pos for _, pos in ordered], dtype=float).reshape(-1, 2).T
        self.ra, self.dec = np.deg2rad((radeg, self.decdeg))

    def nearby(self, position):
        ra, dec = position
        low = np.nextafter(dec - RADIUS_DEG, -np.inf)
        high = np.nextafter(dec + RADIUS_DEG, np.inf)
        lo = self.decdeg.searchsorted(low, side="left")
        hi = self.decdeg.searchsorted(high, side="right")
        sep = angular_separation(np.deg2rad(ra), np.deg2rad(dec), self.ra[lo:hi], self.dec[lo:hi])
        return tuple(sorted(set(self.ids[lo:hi][sep <= RADIUS_RAD])))


class Matcher:
    def __init__(self, run):
        self.run = run
        self.index = PositionIndex(run.positions.items())

    def nearby(self, position):
        return self.index.nearby(position)

    def match(self, objects):
        by_id, by_pos, position_only, disagreements, ambiguous = [], [], [], [], []
        id_tested = pos_tested = 0
        has_positions = False
        for obj in objects:
            id_tested += obj.sid is not None
            id_match = obj.sid if obj.sid in self.run.flags else None
            if id_match is not None:
                by_id.append(id_match)
            if obj.position is None:
                continue
            has_positions = True
            if not self.run.positions:
                continue
            pos_tested += 1
            near = self.nearby(obj.position)
            if len(near) > 1:
                ambiguous.append((obj, near))
            elif near:
                by_pos.append(near[0])
                if id_match is None:
                    position_only.append((obj, near[0]))
                elif id_match != near[0]:
                    disagreements.append((obj, near[0]))
        if pos_tested:
            pos_missing = None
        elif has_positions:
            pos_missing = "no run-list coordinates"
        elif any(obj.position_note for obj in objects):
            pos_missing = next(obj.position_note for obj in objects if obj.position_note)
        else:
            pos_missing = "no coordinates in list"
        return Matches(id_tested, pos_tested, pos_missing, tuple(by_id), tuple(by_pos),
                       position_only, disagreements, ambiguous)


@dataclass(frozen=True)
class Matches:
    id_tested: int
    pos_tested: int
    pos_missing: str | None
    by_id: tuple
    by_pos: tuple
    position_only: list
    disagreements: list
    ambiguous: list


def distinct_objects(objects):
    """Keep ID-keyed objects, folding uniquely nearby position-only rows into them."""
    seen = {}
    id_positions = []
    for obj in objects:
        key = ("id", obj.sid) if obj.sid is not None else ("position", obj.position)
        if key in seen and seen[key].position is not None and obj.position is not None:
            if angular_separation(*np.deg2rad((*seen[key].position, *obj.position))) > RADIUS_RAD:
                raise InputError(f"{obj.origin}: same object has conflicting coordinates")
        if key not in seen or seen[key].position is None:
            seen[key] = obj
        if obj.sid is not None and obj.position is not None:
            id_positions.append((obj.sid, obj.position))
    if not id_positions or all(obj.sid is not None for obj in seen.values()):
        return list(seen.values())

    index = PositionIndex(id_positions)
    distinct = []
    for obj in seen.values():
        if obj.sid is None:
            nearby = index.nearby(obj.position)
            if len(nearby) > 1:
                raise InputError(f"{obj.origin}: coordinates overlap multiple ID-keyed objects")
            if nearby:
                continue
        distinct.append(obj)
    return distinct


APPLE_ZIP = "z24912343/file__gaia_dr4_six_dimmings_v3_files.zip"
RUSSELL_ZIP = "z24930447/retry/space-dealer-v1.0.0.zip"
VANDER_ZIP = "z24878053/retry/wd-fading-gaia-dr4-v1.0.1.zip"
DEVINE_ZIP = "z24904920/file__letter4_dr4_debris_wds_and_lisa_binaries_latex_source.zip"
FROST_ZIP = "gh_frostbyrne/repo.zip"

APPLE_README = File(APPLE_ZIP, "README.txt")
APPLE_EARLY = File(APPLE_ZIP, "dr4check_dr4_gaia_source.csv")
APPLE_SHORTLIST = File(APPLE_ZIP, "fullsky_shortlist_vetted.csv")
RUSSELL_DATA = "slopdealer-space-dealer-dr4-dust-eruption-and-vari-audit-4b34d6b/data/"
RUSSELL_RECEIPT_NAME = "space-dealer-dr4-dust-eruption-and-vari-audit-v1.0.0.zip"
RUSSELL_CENSUS = File(RUSSELL_ZIP, RUSSELL_DATA + "as023_226_high_b_dippers_neowise_vetted.csv",
                      RUSSELL_RECEIPT_NAME)
RUSSELL_SHOWCASE = File(RUSSELL_ZIP, RUSSELL_DATA + "as023_forensic_showcase_and_impostors.csv",
                        RUSSELL_RECEIPT_NAME)
RUSSELL_ORPHANS = File(RUSSELL_ZIP, RUSSELL_DATA + "dr4_vari_summary_433_orphan_ids.csv",
                       RUSSELL_RECEIPT_NAME)
VANDER_README = File(VANDER_ZIP, "CraigVG-wd-fading-gaia-dr4-29dc764/README.md")
VANDER_DATA = "CraigVG-wd-fading-gaia-dr4-29dc764/data/inputs/expand/"
VANDER_RANKED = File(VANDER_ZIP, VANDER_DATA + "top_ranked_vetted_v2.csv")
VANDER_SURVIVORS = File(VANDER_ZIP, VANDER_DATA + "automated_survivors_ranked.csv")
VANDER_CONTROLS = File(VANDER_ZIP, VANDER_DATA + "controls_vetted_v2.csv")
DEVINE_TEX = File(DEVINE_ZIP, "main.tex")
MUK_CONFIRMED = File("z24923266/file__new_eclipsing_binaries_confirmed.csv")
MUK_7 = File("z24923266/file__stage7e_vetting64.csv")
MUK_8 = File("z24923266/file__stage8_vetting.csv")
MUK_FLAGGED = File("z24923266/file__eclipsing_binary_candidates_flagged.csv")
MUK_KNOWN = File("z24923266/file__known_eclipsing_binaries_with_gaia_period.csv")
FROST_DATA = "gaia-dr4-fading-stars-HEAD/catalog/"
FROST_LIST = File(FROST_ZIP, FROST_DATA + "gold_new_dimming_events.csv")
FROST_ALL = File(FROST_ZIP, FROST_DATA + "all_candidates.csv")
FROST_EB = File(FROST_ZIP, FROST_DATA + "dr4_longperiod_eb_ephemeris_test.csv")
MASK_README = File("z24817700/file__README.md")
ACRI_FILES = Path("z23848517/files.txt")
ACRI_RECORD = ACRI_FILES.with_name("record.json")


def verify_acri_snapshot(root):
    """Read the inventory and the saved HTML response without following its link."""
    try:
        inventory = read_limited(root, ACRI_FILES, MAX_RECEIPT_BYTES, "file inventory")
        response = read_limited(root, ACRI_RECORD, MAX_RECEIPT_BYTES, "record response").decode("utf-8")
    except (OSError, ValueError) as exc:
        raise InputError("Acri file inventory or record response could not be read") from exc
    if inventory or not (
        response.startswith("<!doctype html>\n")
        and re.search(r"<title>Redirecting\.\.\.</title>", response)
        and re.search(r'<a href="(/api/records/[0-9]+)">\1</a>', response)
    ):
        raise InputError("Acri empty file inventory and record redirect were not verified")


def apples(root):
    # The README names the headline objects. The shortlist also contains other grades.
    nums = []
    markers = []
    text = APPLE_README.read(root)
    for i, line in enumerate(text.splitlines(), 1):
        m = re.fullmatch(r"\s*Stars? (1|2|3-6).*?, Gaia DR(?:3/DR)?4 ([0-9, ]+)\s*", line)
        if m:
            markers.append(m[1])
            nums.extend((source_id(token), i) for token in m[2].split(","))
    if markers != ["1", "2", "3-6"] or len(nums) != 6:
        raise InputError(f"{APPLE_README.label}: unexpected headline roster")
    info = {obj.sid: obj for obj in distinct_objects(
        csv_file(root, APPLE_EARLY) + csv_file(root, APPLE_SHORTLIST))}
    result = []
    for sid, line in nums:
        if sid not in info:
            raise InputError(f"{APPLE_README.label}:{line}: headline object missing from coordinate tables")
        result.append(info[sid])
    return result


def russell_showcase(root, discoveries):
    allowed = {"DISCOVERY_HERO_DUST_ERUPTION", "DISCOVERY_HOT_DUST_DIPPER",
               "DISCOVERY_EPISODIC_DUST_OCCULTER", "BLIND_CONTROL_COLLISION",
               "BLIND_CONTROL_BOYAJIAN", "VETOED_LS10_GALAXY_BLEND", "VETOED_WISE_HALO",
               "VETOED_AP_RVS_BINARY"}
    return csv_file(root, RUSSELL_SHOWCASE, select_col="category", allowed=allowed,
                    select=lambda value: value.startswith("DISCOVERY_") == discoveries)


def vander(root):
    results = []
    for i, line in enumerate(VANDER_README.read(root).splitlines(), 1):
        m = re.fullmatch(r"RA ([-.0-9]+)°, Dec ([-+.0-9]+)° \(ICRS\); Gaia DR4 "
                         r"\*\*([0-9]+)\*\*\..*", line)
        if m is None:
            m = re.fullmatch(r"\| WDJ[^|]+\| ([-.0-9]+), ([-+.0-9]+) \| ([0-9]+) \|.*", line)
        if m:
            results.append(Object(source_id(m[3]), coordinates(m[1], m[2]),
                                  f"{VANDER_README.label}:{i}"))
    return results


def devine(root, *, controls):
    label = None
    group = 0
    results = []
    for i, line in enumerate(DEVINE_TEX.read(root).splitlines(), 1):
        if line.strip() in (r"\label{tab:debris_wds}", r"\label{tab:lisa_novel}"):
            label = line.strip()
            group = 0
        if label and line.startswith(r"\end{tabular}"):
            label = None
        if label is None:
            continue
        if line.startswith(r"\multicolumn"):
            group += 1
        if group and line.count("&") >= 10 and line.rstrip().endswith(r"\\"):
            is_control = label == r"\label{tab:debris_wds}" and group == 2
            field = line.split("&")[1].strip()
            m = re.fullmatch(r"\\texttt\{([0-9]+)\}", field)
            if not m:
                raise InputError(f"{DEVINE_TEX.label}:{i}: invalid Gaia ID field")
            if is_control == controls:
                results.append(Object(source_id(m[1]), None, f"{DEVINE_TEX.label}:{i}"))
    return results


def mukhanov(root, classification):
    opts = dict(id_col="gaia_dr4_source_id", pos_cols=("ra_deg", "dec_deg"))
    base = {"confirmed": MUK_CONFIRMED, "known": MUK_KNOWN, "flagged": MUK_FLAGGED}
    only = dict(select_col="class", select=lambda value: value == classification)
    return (csv_file(root, base[classification], **opts)
            + csv_file(root, MUK_7, **opts, **only, allowed={"confirmed", "known", "flagged"})
            + csv_file(root, MUK_8, id_col=opts["id_col"], **only,
                       allowed={"confirmed", "known", "flagged", "stage7"}))


@dataclass(frozen=True)
class Sample:
    name: str
    files: tuple[File, ...]
    columns: str
    load: Callable[[Path], list[Object]]
    expected: int
    expected_objects: int | None = None


def single(name, file, expected, *, positions=True):
    return Sample(name, (file,), "source_id, ra, dec" if positions else "source_id only",
                  lambda root: csv_file(root, file, pos_cols=("ra", "dec") if positions else None),
                  expected)


MUK_COLUMNS = "gaia_dr4_source_id, ra_deg/dec_deg (base and stage 7e), ra/dec (stage 8)"
DEVINE_COLUMNS = "Gaia DR4 source_id (second LaTeX table column)"
PRIMARY = (
    Sample("Apples (24912343), note headline", (APPLE_README, APPLE_EARLY, APPLE_SHORTLIST),
           "README star entries; source_id, ra, dec in the CSVs", apples, 6),
    single("Russell AS-023 (24930447), high-latitude census", RUSSELL_CENSUS, 226),
    Sample("Vander Galien (24878053), final vetted", (VANDER_README,),
           "Gaia DR4 source ID and ICRS degrees (README single-object line and table)", vander, 6),
    Sample("Devine (24904920), dipper candidates and featured periodic systems",
           (DEVINE_TEX,), DEVINE_COLUMNS, lambda root: devine(root, controls=False), 10),
    Sample("Mukhanov (24923266), new TESS-confirmed systems", (MUK_CONFIRMED, MUK_7, MUK_8),
           MUK_COLUMNS + "; class=confirmed in stage files",
           lambda root: mukhanov(root, "confirmed"), 413),
    single("Frostbyrne, vetted fading stars", FROST_LIST, 76),
)
SUPPLEMENTARY = (
    single("Apples, full-sky shortlist", APPLE_SHORTLIST, 26),
    Sample("Russell, showcase candidate systems", (RUSSELL_SHOWCASE,),
           "source_id, ra, dec; category=DISCOVERY_*",
           lambda root: russell_showcase(root, True), 3),
    Sample("Russell, showcase controls and vetoes", (RUSSELL_SHOWCASE,),
           "source_id, ra, dec; category=BLIND_CONTROL_* or VETOED_*",
           lambda root: russell_showcase(root, False), 5),
    single("Russell, orphan variability IDs", RUSSELL_ORPHANS, 433, positions=False),
    single("Vander Galien, ranked non-controls before final vetting", VANDER_RANKED, 148),
    single("Vander Galien, automated survivors before final vetting", VANDER_SURVIVORS, 42),
    single("Vander Galien, controls", VANDER_CONTROLS, 16),
    Sample("Devine, dipper and planet controls", (DEVINE_TEX,), DEVINE_COLUMNS,
           lambda root: devine(root, controls=True), 4),
    Sample("Mukhanov, flagged systems", (MUK_FLAGGED, MUK_7, MUK_8),
           MUK_COLUMNS + "; class=flagged in stage files", lambda root: mukhanov(root, "flagged"), 121),
    Sample("Mukhanov, known systems", (MUK_KNOWN, MUK_7, MUK_8),
           MUK_COLUMNS + "; class=known in stage files", lambda root: mukhanov(root, "known"), 23),
    single("Frostbyrne, all event-cut candidates", FROST_ALL, 955),
    single("Frostbyrne, long-period EB side study", FROST_EB, 276),
)


@dataclass(frozen=True)
class Mask:
    obmt_rev: tuple[float, float]
    gaia_day_proxy: tuple[float, float]


@dataclass(frozen=True)
class MaskEvidence:
    mask: Mask
    recommendation_line: int
    code_line: int
    minimum_g: float
    definition_window: tuple[float, float]
    definition_line: int
    proxy_line: int
    proxy_offset: float
    proxy_basis_line: int
    aggregate_line: int


def read_mask(root):
    lines = MASK_README.read(root).splitlines()
    interval = rf"({DECIMAL})[–-]({DECIMAL})"

    def find(pattern, description):
        hits = [(line_no, match) for line_no, line in enumerate(lines, 1)
                if (match := re.search(pattern, line))]
        if len(hits) != 1:
            raise InputError(f"{MASK_README.label}: cannot verify {description}")
        return hits[0]

    def numbers(match):
        values = tuple(map(float, match.groups()))
        if not all(map(math.isfinite, values)):
            raise InputError(f"{MASK_README.label}: nonfinite mask metadata")
        return values

    recommendation_line, recommendation = find(
        rf"recommended mask rejects G-band epoch photometry at OBMT {interval} "
        rf"in all FoVs and CCD rows, at least for G ≥\s*({DECIMAL})\.",
        "recommended OBMT mask and magnitude range")
    code_line, code = find(rf"^bad = \(rev >= ({DECIMAL})\) & \(rev <= ({DECIMAL})\)$",
                           "inclusive OBMT predicate")
    proxy_line, proxy = find(rf"^With only `g_obs_time`, reject {interval} \(padded for ",
                             "Gaia-day proxy mask")
    basis_line, basis = find(rf"`g_obs_time` \(BJD_TCB [−-] ({DECIMAL}), d\)", "Gaia-day time basis")
    definition_line, definition = find(rf"^Definitions: W = OBMT {interval} \(mask window\)",
                                       "mask window W")
    aggregate_line, _ = find(
        r"^All files are aggregate statistics\. They contain no source identifiers and no sky coordinates\.$",
        "aggregate-only statement")

    obmt_min, obmt_max, minimum_g = numbers(recommendation)
    mask = Mask(numbers(code), numbers(proxy))
    if mask.obmt_rev != (obmt_min, obmt_max):
        raise InputError(f"{MASK_README.label}: prose and inclusive predicate disagree")
    if mask != Mask((2227.8, 2242.7), (1953.78, 1957.53)):
        raise InputError(f"{MASK_README.label}: mask differs from pinned snapshot")
    definition_min, definition_max = numbers(definition)
    if definition_min > definition_max:
        raise InputError(f"{MASK_README.label}: reversed mask window W")
    return MaskEvidence(mask, recommendation_line, code_line, minimum_g, (definition_min, definition_max),
                        definition_line, proxy_line, numbers(basis)[0], basis_line, aggregate_line)


@dataclass(frozen=True)
class MaskCount:
    count: int | None
    fixed_total: int
    fixed_with_complete_times: int
    matched_ids: tuple | None


def count_fixed_events_in_mask(fixed_ids, events, *, time_field, time_scale, mask):
    """Count distinct fixed sources with any event time in the inclusive mask.

    Rows must carry source_id and the specified event-time field (e.g. t_peak_gaia).
    Use obmt_rev for the exact OBMT mask or gaia_day_proxy for the author's padded
    BJD(TCB) minus 2455197.5 proxy. An absent/invalid fixed time or empty roster
    leaves the total unavailable. The caller must supply the complete event roster.
    """
    if time_scale not in ("obmt_rev", "gaia_day_proxy"):
        raise ValueError("specify obmt_rev or gaia_day_proxy explicitly")
    lo, hi = getattr(mask, time_scale)
    fixed = {source_id(sid) for sid in fixed_ids}
    covered, missing, inside = set(), set(), set()
    for row in events:
        sid = source_id(row["source_id"])
        if sid not in fixed:
            continue
        try:
            time = decimal_float(row.get(time_field))
        except (TypeError, ValueError, OverflowError):
            missing.add(sid)
            continue
        if not math.isfinite(time):
            missing.add(sid)
            continue
        covered.add(sid)
        if lo <= time <= hi:
            inside.add(sid)
    complete = len(covered - missing)
    if not fixed or complete != len(fixed):
        return MaskCount(None, len(fixed), complete, None)
    return MaskCount(len(inside), len(fixed), complete, tuple(sorted(inside)))


def analyze(root, sample, matcher):
    rows = sample.load(root)
    if not rows or len(rows) != sample.expected:
        raise InputError(f"unexpected listed row count {len(rows)} (expected {sample.expected})")
    objects = distinct_objects(rows)
    expected_objects = sample.expected if sample.expected_objects is None else sample.expected_objects
    if len(objects) != expected_objects:
        raise InputError(f"unexpected distinct-object count {len(objects)} (expected {expected_objects})")
    return len(rows), objects, matcher.match(objects)


def matched_counts(ids, run):
    unique = set(ids)
    cohorts = "/".join(str(sum(run.flags[sid][i] for sid in unique)) for i in range(len(FLAGS)))
    return f"{len(ids)} ({len(unique)}; {cohorts})"


def na(reason):
    return f"n/a ({reason})"


def untested_row(label, reason):
    print(f"| {label} | " + " | ".join([na(reason)] * 7) + " |")


def table(root, samples, matcher, *, no_list=()):
    print("| Work / stage | Listed rows | Parsed objects | ID tested | ID matches | "
          "Position tested | Position matches | Ambiguous positions |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    output, failures = [], []
    for sample in samples:
        try:
            listed, objects, matches = analyze(root, sample, matcher)
        except InputError as exc:
            untested_row(sample.name, "list failed verification")
            failures.append((sample, str(exc)))
            continue
        id_na = na("no IDs in list")
        pos_na = na(matches.pos_missing)
        id_tested = f"{matches.id_tested:,}" if matches.id_tested else id_na
        pos_tested = f"{matches.pos_tested:,}" if matches.pos_tested else pos_na
        id_result = matched_counts(matches.by_id, matcher.run) if matches.id_tested else id_na
        pos_result = matched_counts(matches.by_pos, matcher.run) if matches.pos_tested else pos_na
        ambiguous = len(matches.ambiguous) if matches.pos_tested else pos_na
        print(f"| {sample.name} | {listed:,} | {len(objects):,} | {id_tested} | {id_result} | "
              f"{pos_tested} | {pos_result} | {ambiguous} |")
        output.append((sample, matches))
    for label, reason in no_list:
        untested_row(label, reason)
    print()
    return output, failures


def render(root, matcher, *, snapshot2_root=None):
    run = matcher.run
    total, fixed, v21, delta = run.counts
    try:
        verify_acri_snapshot(root)
        acri_error = None
    except InputError as exc:
        acri_error = str(exc)
    try:
        evidence = read_mask(root)
        mask_error = None
    except InputError as exc:
        evidence = None
        mask_error = str(exc)
    acri_no_list = "record redirect and empty file inventory"
    mask_unverified = "study evidence not verified"
    print("# Competitor cross-match\n")
    print(f"`{run.path.name}` contains {run.raw_rows:,} input rows and {total:,} unique run-list sources "
          f"after deduplication. Of those {total:,}, {fixed:,} are in_fixed, {v21:,} in_v21, "
          f"and {delta:,} in_v1_delta. These cohorts overlap. Position coverage is "
          f"{len(run.positions):,}/{total:,} sources, with {run.esa_count:,}/{fixed:,} fixed sources "
          "using ESA coordinates.\n")
    print("## How to read the counts\n")
    print("Listed counts are input rows in the named stage, after any documented class filter. Parsed "
          "counts are distinct objects with an exact int64 ID and/or a valid coordinate pair. "
          "Position-only rows are folded into a uniquely nearby ID-keyed object within the same "
          "radius used for matching. A row near multiple ID-keyed objects invalidates the list. "
          "Tested counts give the eligible denominator per method. Match cells show "
          "`matched competitor objects (distinct run-list IDs; in_fixed/in_v21/in_v1_delta)`. "
          "Cohort counts use the distinct matched run-list IDs as denominator. Zero means tested "
          "with no matches. `n/a (reason)` marks a comparison that could not be made.\n")
    print(f"ID matches are exact numeric equality, not a DR3-to-DR4 identity map. Gaia DR3 IDs can "
          f"differ from DR4 IDs. Position matches independently use spherical separation at most "
          f"{RADIUS_ARCSEC:.1f} arcsec, even when an ID exists. No positions were propagated between "
          "epochs. Input epochs are not harmonized, so proper motion, coordinate rounding and "
          "reassigned IDs may cause missed or misleading matches. Positions falling near multiple "
          "run-list sources are reported as ambiguous and not counted as matches. Exact ID results "
          "remain separate from positional disagreements. An overlap is not event confirmation.\n")
    print("The run list is deduplicated before matching. For each source the full ESA pair takes "
          "precedence. Otherwise the first complete legacy pair in Parquet order is used. Missing "
          "positions are not inferred from IDs, and inconsistent run-list duplicates are rejected. "
          "No remote catalog lookups were used.\n")
    print("## Headline comparison lists\n")
    primary, failed1 = table(root, PRIMARY, matcher, no_list=(
        ("Taubenheim (24817700), mask study",
         "aggregate-only study" if evidence else mask_unverified),
        ("Acri (23848517)", acri_no_list if acri_error is None else "snapshot not verified"),
    ))
    print("## Supplementary lists\n")
    print("These stages can overlap with the headline or each other. Some contain known objects, "
          "quality vetoes or artifacts. They are not added to the headline counts. Supporting "
          "epoch rows, duplicate measurements, aggregate statistics and objects named only in prose "
          "outside the designated lists are not counted as additional lists. Mukhanov's stage 8 "
          "rows marked `stage7` are excluded.\n")
    extra, failed2 = table(root, SUPPLEMENTARY, matcher)
    print("## List provenance and matched run-list source IDs\n")
    print("Paths are relative to `competitors/`. An exclamation mark separates a ZIP path from "
          "its selected member. IDs are decimal integers.\n")
    retries = {file.path: file for sample, _ in primary + extra for file in sample.files
               if file.receipt_path.parent.name == "retry"}
    for path, file in sorted(retries.items()):
        print(f"- `{path}` was verified against `{file.receipt_path.as_posix()}`.")
        if original := file.original_mismatch(root):
            print(f"  The original receipt `{original.as_posix()}` records an MD5 mismatch for this file.")
        else:
            print(f"  Original receipt mismatch: {na('no verified mismatch record')}.")
    if retries:
        print()
    for sample, matches in primary + extra:
        print(f"### {sample.name}\n")
        print("Input files are " + ", ".join(f"`{file.label}`" for file in sample.files)
              + f". Matching fields are {sample.columns}.\n")
        for label, ids, tested, reason in (
            ("ID", matches.by_id, matches.id_tested, "no IDs in list"),
            ("Position", matches.by_pos, matches.pos_tested, matches.pos_missing),
        ):
            result = (", ".join(f"`{sid}`" for sid in sorted(set(ids))) or "0") if tested else na(reason)
            print(f"- {label} matches: {result}.")
        for label, entries in (("Position matches without an ID hit", matches.position_only),
                               ("ID versus position disagreements", matches.disagreements),
                               ("Ambiguous positions", matches.ambiguous)):
            if entries:
                values = []
                for obj, hits in entries:
                    identity = f"`{obj.sid}`" if obj.sid is not None else f"`{obj.origin}`"
                    targets = ", ".join(f"`{sid}`" for sid in (hits if isinstance(hits, tuple) else (hits,)))
                    values.append(f"{identity} to {targets}")
                print(f"- {label}: " + ", ".join(values) + ".")
        print()
    print("## Missing or unverified inputs\n")
    if acri_error is None:
        print(f"- Acri overlap: {na(acri_no_list)}. `{ACRI_FILES.as_posix()}` is empty and "
              f"`{ACRI_RECORD.as_posix()}` contains a redirect response.")
    else:
        print(f"- Acri overlap: {na(acri_error)}.")
    if evidence:
        print(f"- Taubenheim overlap: {na('no object list')}. The study README states that the "
              f"files supply only aggregate statistics without source IDs or coordinates "
              f"(`{MASK_README.label}:{evidence.aggregate_line}`).")
    else:
        print(f"- Taubenheim overlap: {na(mask_unverified)}. {mask_error}")
    for sample, error in failed1 + failed2:
        print(f"- {sample.name}: {na('list failed verification')}. {error}")
    print("\n## Taubenheim time mask\n")
    if evidence:
        render_mask(evidence, run, fixed)
    else:
        print(f"Fixed sources inside the mask: {na('mask evidence failed verification')}. {mask_error}\n")
    rc2 = 0
    if snapshot2_root is not None:
        from tools.crossmatch_snapshot2 import render_snapshot2

        snap1_ids = (
            None
            if (failed1 or failed2)
            else {sid for _, m in primary + extra for sid in (*m.by_id, *m.by_pos)}
        )
        rc2 = render_snapshot2(snapshot2_root, matcher, snap1_ids)
    cmd = f"python -B tools/crossmatch_competitors.py --context {shlex.quote(str(root.parent))}"
    if snapshot2_root is not None:
        cmd += f" --snapshot2 {shlex.quote(str(snapshot2_root))}"
    print(f"Regenerate offline with `{cmd} > docs/COMPETITOR_CROSSMATCH.md`.")
    return int(bool(failed1 or failed2 or acri_error or mask_error or rc2))


def render_mask(evidence, run, fixed):
    label = MASK_README.label
    mask = evidence.mask
    if run.event_time_columns:
        reason = "event-time columns present but no complete fixed-source event roster verified"
    else:
        reason = f"no recognized event-time columns in the `{run.path.name}` schema"
    total = run.counts[0]
    print(f"Fixed sources inside the recommended mask: {na(reason)}. "
          f"The release run-list denominator is {total:,} unique sources "
          f"(of which {fixed:,} are fixed seed sources) from the deduplicated `{run.path.name}`.\n")
    print(f"The recommended inclusive OBMT mask is {mask.obmt_rev[0]} to {mask.obmt_rev[1]} revolutions "
          f"(`{label}:{evidence.recommendation_line},{evidence.code_line}`), at least for G >= "
          f"{evidence.minimum_g}. The README defines mask window W as "
          f"{evidence.definition_window[0]} to {evidence.definition_window[1]} revolutions "
          f"(`{label}:{evidence.definition_line}`). A temporal comparison uses the recommended "
          "window without a magnitude cut.\n")
    print("For rehearsal outputs, pass fixed IDs and event rows to `count_fixed_events_in_mask` "
          "with an explicit time field and scale. Count a source once if any of its selected "
          "event times lies inside. Use OBMT revolutions for the exact window. For Gaia day times "
          f"such as `t_peak_gaia`, use the author's padded proxy of {mask.gaia_day_proxy[0]} to "
          f"{mask.gaia_day_proxy[1]} days in BJD(TCB) minus {evidence.proxy_offset} "
          f"(`{label}:{evidence.proxy_line},{evidence.proxy_basis_line}`). A proxy count is not an exact "
          "OBMT count. Incomplete fixed-source times withhold the count.\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", type=Path, required=True)
    parser.add_argument("--snapshot2", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        run = read_runlist(args.context / "runlist.parquet")
        if run.counts != EXPECTED_RUN_COUNTS:
            raise InputError(f"unexpected run-list counts (total/fixed/v2.1/v1 delta): {run.counts}")
        return render(args.context / "competitors", Matcher(run), snapshot2_root=args.snapshot2)
    except InputError as exc:
        print(f"Cross-match withheld: {exc}", file=sys.stderr)
        return 1
