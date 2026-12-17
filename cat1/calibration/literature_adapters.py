"""Explicit, local readers for independent literature eclipse ephemerides."""

import csv
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from html.parser import HTMLParser
import math
import re
from types import MappingProxyType
import warnings

from astropy.coordinates import Angle, SkyCoord
from astropy.io.votable import exceptions as vo
from astropy import units as u
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import votable_inline
from cat1.archival.schema import position


CATALOGUES = ("kepler", "tess", "ztf", "ogle")
PRODUCTION_CATALOGUES = ("kepler", "tess")
# Owner decision D11-B (2026-12-08, research/owner_answer_20261208_a8_d11_ka3.txt):
# ZTF Chen 2020 stage S4 joins Kepler and TESS in all four G bins and all tests.
# Fixed deduplication precedence: Kepler > TESS > ZTF S4.
PRODUCTION_CATALOGUES_D11B = ("kepler", "tess", "ztf")
# Rule 28: Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, opened 2026-12-08;
# research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md): Sect. 5.2 lines 799-800:
# "In this paper, we classify all eclipsing binaries into EW and EA types."
ZTF_EB_TYPES = ("EA", "EW")
# Rule 28: Chen et al. (2020), ApJS 249, 18, Sect. 5 / Table 2 (research/ztf_chen2020_sources_20261207.md:15;
# research/ztf_table2_header_excerpt_20261208.txt line 16): "Heliocentric Julian Date (HJD) of the minimum T_0"
# stored as HJD - 2400000.5; time scale has no source found (research/ztf_z3_nosource_records_20261208.md).
ZTF_HJD_OFFSET_JD = 2400000.5
ZTF_S4_FILE = "ztf_s4_rows.parquet"
# Rule 28: Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, opened 2026-12-08;
# research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md and research/ztf_chen2020_sources_20261207.md).
# Sect. 5.2 Table 4 (lines 872-893): Total sample EW 95.6% (98.7%), EA 84.3% (99.2%); footnote b:
# "The purities in brackets only account for contamination by non-binary variables."
ZTF_PURITY_DISCLOSURE = MappingProxyType({
    "ew_purity_pct": 95.6,
    "ea_purity_pct": 84.3,
    "ew_non_eclipse_only_pct": 98.7,
    "ea_non_eclipse_only_pct": 99.2,
    "source": "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2)",
    "section": "Sect. 5.2, Table 4 (footnote b)",
    "quote": (
        "Table 4 Total sample: EW 95.6% (98.7%), EA 84.3% (99.2%); footnote b: "
        "'The purities in brackets only account for contamination by non-binary variables.'"
    ),
    "opened_date": "2026-12-08",
    "opened_record": "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md",
    "sources_record": "research/ztf_chen2020_sources_20261207.md",
})


def ztf_purity_note():
    p = ZTF_PURITY_DISCLOSURE
    return (
        f"ZTF Chen 2020 purity ({p['source']}, {p['section']}): "
        f"EW {p['ew_purity_pct']}%, EA {p['ea_purity_pct']}% "
        f"(non-eclipse contamination only: EW {p['ew_non_eclipse_only_pct']}%, EA {p['ea_non_eclipse_only_pct']}%)."
    )


def ztf_purity_disclosure():
    return dict(ZTF_PURITY_DISCLOSURE, note=ztf_purity_note())
KEPLER_FLAGS = ("HB", "DV", "TM", "TA", "TT", "FP", "Pl", "L")
VILLANOVA = "villanova"
# Rule 28 / FP13: SHA-256 of the verified bucket copy
# gs://your-gcs-bucket/v1_release/snapshots/literature_raw_20261207/kepler_villanova_html_all.html
# (2,574,673 bytes, generation 1796642595076861; receipt_kepler_retry.txt: HTTP 200 at 2026-12-07T11:23:13Z;
# exact match with calinp1_report.md:16 and VillanovaTable.checked_rows(2920) verified on 2026-12-09).
# Label: source fact from the reviewed bucket snapshot (Villanova Request #11, owner approval 2026-12-06).
VILLANOVA_SNAPSHOT_SHA256 = "b4efa631f8d91f9736824f2d081231e63e57c64114fbba62d902bbee274c21dc"
VILLANOVA_ROWS = 2920  # Reviewed Villanova Request #11, not the Kirk catalogue count.
# Rule 28 / FP13: SHA-256 of the verified bucket copy
# gs://your-gcs-bucket/v1_release/snapshots/literature_raw_20261207/tess_ebs_s0001-s0026_v1.0_cat.csv
# (1,898,138 bytes, generation 1796642519349647; receipt.txt: HTTP 200 at 2026-12-07T11:21:56Z;
# exact match with Prsa et al. (2022) HLSP TESS EB s0001-s0026 v1.0 catalogue, 4,584 rows, verified on 2026-12-09).
# Label: source fact from the reviewed bucket snapshot (TESS HLSP s0001-s0026 v1.0).
TESS_SNAPSHOT_SHA256 = "97e81f6c01716a431379ab6bd37d1182b611a485107110e0eba830f817ba7a8f"
TESS_ROWS = 4584  # Prsa et al. (2022) HLSP TESS EB s0001-s0026 v1.0 row count.
VILLANOVA_FORMAT = "html_all"
VILLANOVA_FILE = "kepler.html"
VILLANOVA_HEADER = ("KIC/EPIC", "InCat", "Mult", "period", "period error", "bjd0", "bjd0 error",
                     "pdepth", "sdepth", "pwidth", "swidth", "sep", "morph", "RA", "DEC", "kmag", "Flags")
VILLANOVA_FLAGS = (*KEPLER_FLAGS, "UNC", "FB", "TI", "QAM", "Pu", "REF", "OCC", "TP", "M", "SPD", "Sp")
VILLANOVA_SELECTORS = dict(id="KIC/EPIC", in_catalog="InCat", period="period", period_error="period error",
                          epoch="bjd0", epoch_error="bjd0 error", width="pwidth", ra="RA", dec="DEC", mag="kmag",
                          **{flag: flag for flag in KEPLER_FLAGS})
VILLANOVA_FLAG_VALUES = {"true": ["True"], "false": ["False"]}
# Exact missing literals in the reviewed HTML capture. pdepth includes the
# observed nonpositive depths, which cannot supply a usable eclipse depth.
VILLANOVA_SENTINELS = {
    "period error": {"-1"},
    "bjd0 error": {"-1"},
    "pdepth": {
        "0.0000", "-0.0001", "-0.0002", "-0.0003", "-0.0004", "-0.0005", "-0.0006", "-0.0007",
        "-0.0008", "-0.0009", "-0.0010", "-0.0011", "-0.0013", "-0.0014", "-0.0015", "-0.0017",
        "-0.0018", "-0.0019", "-0.0021", "-0.0023", "-0.0027", "-0.0028", "-0.0037", "-0.0042",
        "-0.0045", "-0.0049", "-0.0059", "-0.0060", "-0.0115", "-0.0311", "-0.2432",
    },
    "sdepth": {"-1.0000"},
    "swidth": {"-1.0000"},
    "morph": {"-1.00"},
    "RA": {"-1.0000"},
    "DEC": {"-1.0000"},
    "kmag": {"-1.0000"},
}
VILLANOVA_REQUIRED_EPHEMERIS = {"period": "period", "epoch": "bjd0", "width": "pwidth"}
VILLANOVA_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
KIRK2016 = "kirk2016_vizier"
KEPLER_SOURCE_LABELS = {VILLANOVA: "Live Villanova", KIRK2016: "Kirk 2016 fallback (VizieR)"}
KIRK2016_DATASET = "J/AJ/151/68"
KIRK2016_ROWS = {"catalog": 2876, "table1": 173, "table8": 43, "table9": 32}
KIRK2016_FLAG_TABLES = {"HB": "table1", "DV": "table8", "L": "table9"}
KIRK2016_MISSING_FLAGS = ("TM", "TA", "TT", "Pl", "FP")
KIRK2016_OWNER_DECISION = "research/owner_answer_20261206_kepler_fallback.txt"
KIRK2016_COLUMNS = dict(id="KIC", ra="_RA", dec="_DE", mag="Kpmag", epoch="BJD0",
                        period="Per", epoch_error="e_BJD0", period_error="e_Per")
KIRK2016_README_COLUMNS = {"KIC", "Per", "e_Per", "BJD0", "e_BJD0", "Morph",
                           "GLON", "GLAT", "Kpmag", "Teff", "SC"}
KIRK2016_COORDINATES = "SIMBAD-derived VizieR _RA/_DE, FK5 J2000, converted to ICRS for matching"
KIRK2016_LIMITATIONS = (
    "TM, TA, TT, Pl and FP exclusions could not be applied. False positives were already removed "
    "from the published catalogue, but the live FP list is unavailable.",
    "No primary eclipse width is published in these catalogue rows, so none supplies a scored eclipse window.",
)
OGLE_REDUCED_OFFSET = 2450000.0
VOTABLE_METADATA_WARNINGS = (vo.W06, vo.W27, vo.W42, vo.W48, vo.W50)
BASE = {"id", "ra", "dec", "mag", "epoch", "period", "epoch_error", "period_error"}
FIELDS = {
    "kepler": {"catalog": BASE | {"width", "in_catalog", *KEPLER_FLAGS}},
    "tess": {"catalog": BASE | {"signal_id", "width_pf", "width_2g", "morphology"}},
    "ztf": {"s4_rows": {"source_id", "ztf_id", "ztf_type", "ra", "dec", "ztf_period_days", "ztf_t0_hjd", "gaia_g_mag"}},
    "ogle": {"widths": {"id", "period", "width"}, "ephemerides": {"id", "epoch", "period", "mag"},
             "coordinates": {"id", "ra", "dec", "subtype"}},
}


@dataclass(frozen=True)
class Eclipse:
    catalogue_id: str
    ra: float
    dec: float
    mag: float
    epoch: float
    time_system: str
    offset_jd: float
    period: float
    epoch_error: float
    period_error: float
    width: float | None
    truth_type: str | None = None
    gaia_source_id: int | None = None
    width_2g: float | None = None


def kepler_source_info(mode, row_counts):
    source = dict(mode=mode, label=KEPLER_SOURCE_LABELS[mode], row_counts=row_counts,
                  missing_flags=[], exclusions_not_applied=[], limitations=[])
    if mode == KIRK2016:
        source.update(missing_flags=list(KIRK2016_MISSING_FLAGS),
                      exclusions_not_applied=list(KIRK2016_MISSING_FLAGS),
                      limitations=list(KIRK2016_LIMITATIONS), owner_decision=KIRK2016_OWNER_DECISION,
                      coordinate_source=KIRK2016_COORDINATES, coordinate_epoch_jyear=2000.0,
                      original_time_system="BJD(TDB)", original_epoch_offset_jd=2400000.0)
    return source


def kirk2016_source():
    return kepler_source_info(KIRK2016, KIRK2016_ROWS.copy())


def reported_kepler_source(audit):
    """Return canonical Kepler provenance, or None when no Kepler catalogue is audited."""
    if audit is None:
        return None
    if not isinstance(audit, dict) or not isinstance(catalogues := audit.get("catalogues", {}), dict):
        raise ValueError("Invalid literature catalogue audit")
    if "kepler" not in catalogues:
        if audit.get("kepler_source") is not None:
            raise ValueError("Invalid literature Kepler source without a Kepler catalogue")
        return None
    counts = catalogues["kepler"]
    if not isinstance(counts, dict):
        raise ValueError("Invalid literature Kepler catalogue audit")
    if "kepler_source" not in audit:
        # Older audited truth tables predate the fallback.
        count = counts.get("catalogue_rows")
        if count is not None and (type(count) is not int or count < 0):
            raise ValueError("Invalid literature Kepler catalogue row count")
        return kepler_source_info(VILLANOVA, {"catalog": count})
    source = audit["kepler_source"]
    mode = source.get("mode") if isinstance(source, dict) else None
    if not isinstance(mode, str) or mode not in KEPLER_SOURCE_LABELS:
        raise ValueError("Invalid literature Kepler source mode")
    if mode == KIRK2016:
        expected = kirk2016_source()
    else:
        rows = source.get("row_counts")
        count = rows.get("catalog") if isinstance(rows, dict) else None
        if type(count) is not int or count < 0:
            raise ValueError("Invalid literature Kepler source row count")
        expected = kepler_source_info(VILLANOVA, {"catalog": count})
    if source != expected:
        raise ValueError(f"Invalid literature Kepler source metadata for {KEPLER_SOURCE_LABELS[mode]}")
    return expected


def kirk2016_filename(role):
    return f"kepler_kirk2016_{role}.tsv"


def kirk2016_table(path, role):
    """Read one ASU TSV table without treating its metadata or units as rows."""
    with path.open(encoding="utf-8-sig", newline="") as stream:
        names, records = [], []
        for line in stream:
            line = line.rstrip("\r\n")
            if line.startswith("#"):
                if line.startswith("#Name:"):
                    names.append(line.partition(":")[2].strip())
                if line.startswith(("#ERROR", "#INFO\tError", "#INFO\tQUERY_STATUS=ERROR",
                                    "#INFO\tQUERY_STATUS=OVERFLOW")):
                    raise ValueError(f"{path.name}: VizieR returned an error or incomplete table")
            elif line.strip():
                records.append(line)
    if names != [KIRK2016_DATASET, f"{KIRK2016_DATASET}/{role}"] or len(records) < 3:
        raise ValueError(f"{path.name}: expected one VizieR {role} table")
    header, units, rule, *rows = (line.split("\t") for line in records)
    required = KIRK2016_README_COLUMNS | {"_RA", "_DE"} if role == "catalog" else {"KIC"}
    if (len(header) != len(set(header)) or not required <= set(header)
            or len(units) != len(header) or len(rule) != len(header)
            or not all(re.fullmatch(r"-+", cell) for cell in rule)):
        raise ValueError(f"{path.name}: unexpected VizieR TSV headers")
    if role == "catalog" and any(units[header.index(c)].strip() != "deg" for c in ("_RA", "_DE")):
        raise ValueError(f"{path.name}: expected VizieR coordinates in degrees")
    if any(len(row) != len(header) for row in rows):
        raise ValueError(f"{path.name}: inconsistent VizieR TSV row width")
    if len(rows) != KIRK2016_ROWS[role]:
        raise ValueError(f"{path.name}: incomplete or changed VizieR row count: {len(rows)}")
    return header, [dict(zip(header, row)) for row in rows]


def kirk2016_rows(tables):
    """Map CDS columns and paper table membership, keeping unavailable flag values null."""
    def kic(row):
        raw = token(row["KIC"])
        if not re.fullmatch(r"[0-9]+", raw) or int(raw) == 0:
            raise ValueError(f"Invalid VizieR KIC: {raw!r}")
        return str(int(raw))

    flags = {flag: {kic(row) for row in tables[role]} for flag, role in KIRK2016_FLAG_TABLES.items()}
    for source in tables["catalog"]:
        row = {key: source[column] for key, column in KIRK2016_COLUMNS.items()}
        key = kic(source)
        yield dict(row, id=key, width=None, in_catalog=True,
                   **{flag: key in ids for flag, ids in flags.items()},
                   **dict.fromkeys(KIRK2016_MISSING_FLAGS))


def read_kirk2016(files, spec, policy, counts):
    tables = {role: kirk2016_table(files[role][0], role)[1] for role in KIRK2016_ROWS}
    rows = list(kirk2016_rows(tables))
    multiplicity = Counter(row["id"] for row in rows)
    counts["catalogue_rows"] = len(rows)
    counts["unique_kic"] = len(multiplicity)
    counts["multi_ephemeris_kic"] = sum(size > 1 for size in multiplicity.values())
    counts["long_table_rows_not_in_catalog"] = len({int(row["KIC"]) for row in tables["table9"]}
                                                   - {int(key) for key in multiplicity})
    for row in rows:
        if multiplicity[row["id"]] > 1:
            counts["ambiguous_within_catalogue"] += 1
            continue
        flagged = [flag for flag in KIRK2016_FLAG_TABLES if row[flag] is True]
        if flagged:
            counts["kepler_flags"] += 1
            counts.update(f"excluded_{flag}" for flag in flagged)
            continue
        ra, dec = coordinates(row, "degrees")
        if position(ra, dec):
            icrs = SkyCoord(ra=ra * u.deg, dec=dec * u.deg, frame="fk5").icrs
            row.update(ra=icrs.ra.deg, dec=icrs.dec.deg)
        if number(row["mag"]) == -1:
            row["mag"] = None
        eclipse = normalized(row["id"], row, row, "degrees", row["width"], "BJD(TDB)", 2400000.0, counts,
                             require_timing=False)
        if eclipse is not None:
            yield eclipse


def number(value):
    if isinstance(value, (bool, np.bool_)):
        return math.nan
    try:
        return float(value)
    except (ValueError, TypeError):
        return math.nan


def token(value):
    return "" if value is None else str(value).strip()


def columns(path, layout, required, *, optional=()):
    """Project only explicit selectors and reject missing columns and ragged text."""
    if not isinstance(layout, dict) or set(layout) != {"format", "columns"}:
        raise ValueError(f"{path.name}: expected an explicit column layout")
    fmt, mapping = layout["format"], layout["columns"]
    if (not isinstance(mapping, dict) or not required <= mapping.keys()
            or mapping.keys() - required - set(optional)):
        raise ValueError(f"{path.name}: missing or unexpected mapped columns")
    named = fmt in ("csv", "tsv", "votable")
    if named:
        valid = all(isinstance(s, str) and s.strip() for s in mapping.values())
    elif fmt == "whitespace":
        valid = all(type(s) is int and s >= 0 for s in mapping.values())
    elif fmt == "fixed_width":
        valid = all(isinstance(s, list) and len(s) == 2 and all(type(i) is int for i in s)
                    and 0 <= s[0] < s[1] for s in mapping.values())
    else:
        raise ValueError(f"{path.name}: unsupported format {fmt!r}")
    if not valid or len({tuple(s) if isinstance(s, list) else s for s in mapping.values()}) != len(mapping):
        raise ValueError(f"{path.name}: invalid or reused column selector")

    def indices(header):
        missing = set(mapping.values()) - set(header)
        if missing or len(set(header)) != len(header):
            raise ValueError(f"{path.name}: missing mapped columns {sorted(missing)} or duplicate column names")
        return {key: header.index(selector) for key, selector in mapping.items()}

    if fmt == "votable":
        def check(root):
            for element in root.iter():
                if votable_inline.local_name(element.tag) == "INFO":
                    name = element.get("name", "").upper()
                    if (element.get("ID", "").upper() == "ERROR" or name == "ERROR"
                            or (name == "QUERY_STATUS" and element.get("value", "").upper() != "OK")):
                        raise ValueError(f"{path.name}: VOTable reports an incomplete or failed query")

        with warnings.catch_warnings():
            warnings.simplefilter("error", vo.VOWarning)
            for warning in VOTABLE_METADATA_WARNINGS:
                warnings.simplefilter("ignore", warning)
            try:
                document = votable_inline.parse(path.read_bytes(), check=check, verify="warn")
            except vo.VOWarning as exc:
                raise ValueError(f"{path.name}: {exc}") from exc
        tables = list(document.iter_tables())
        if len(tables) != 1:
            raise ValueError(f"{path.name}: expected one VOTable table")
        table = tables[0]
        idx = indices([field.ID for field in table.fields])
        for record, mask in zip(table.array.data, table.array.mask, strict=True):
            row = {}
            for key, i in idx.items():
                value, masked = record[i], mask[i]
                # Variable-length arrays can have a scalar outer mask.
                if np.ndim(masked) != 0 or np.ndim(value) != 0:
                    raise ValueError(f"{path.name}: non-scalar VOTable cell in FIELD {mapping[key]!r}")
                row[key] = None if masked else value
            yield row
        return

    with path.open(encoding="utf-8-sig", newline="") as stream:
        if named:
            reader = csv.reader(stream, delimiter="," if fmt == "csv" else "\t", strict=True)
            try:
                header = next(reader, [])
                idx = indices(header)
                for record in reader:
                    if not record:
                        continue
                    if len(record) != len(header):
                        raise ValueError(f"{path.name}:{reader.line_num}: missing mapped column or ragged row")
                    yield {key: record[i] for key, i in idx.items()}
            except csv.Error as exc:
                raise ValueError(f"{path.name}: {exc}") from exc
        else:
            for lineno, line in enumerate(stream, 1):
                line = line.rstrip("\r\n")
                if not line.strip():
                    continue
                parts = line.split() if fmt == "whitespace" else line
                if any((s if fmt == "whitespace" else s[1] - 1) >= len(parts) for s in mapping.values()):
                    raise ValueError(f"{path.name}:{lineno}: missing mapped column")
                yield {key: parts[s] if fmt == "whitespace" else parts[s[0]:s[1]] for key, s in mapping.items()}


def keyed(rows, identifier):
    keys = set()
    for row in rows:
        key = identifier(row)
        if not key or key in keys:
            raise ValueError(f"Missing or duplicate catalogue identifier: {key!r}")
        keys.add(key)
        yield key, row


def coordinates(row, fmt):
    if fmt == "degrees":
        return number(row["ra"]), number(row["dec"])
    try:
        return Angle(token(row["ra"]), unit=u.hourangle).degree, Angle(token(row["dec"]), unit=u.deg).degree
    except (ValueError, TypeError):
        return math.nan, math.nan


def phase_width(value):
    return math.isfinite(value) and 0 < value < 1


def villanova_snapshot_pin():
    digest, rows = VILLANOVA_SNAPSHOT_SHA256, VILLANOVA_ROWS
    if digest is None:
        raise ValueError("Kepler Villanova snapshot not pinned; owner decision TESS first")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest) or type(rows) is not int or rows < 1:
        raise ValueError("Invalid reviewed Kepler Villanova snapshot hash or row count")
    return digest, rows


def tess_snapshot_pin():
    digest, rows = TESS_SNAPSHOT_SHA256, TESS_ROWS
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest) or type(rows) is not int or rows < 1:
        raise ValueError("Invalid reviewed TESS snapshot hash or row count")
    return digest, rows


class VillanovaTable(HTMLParser):
    """Extract the reviewed table from already verified snapshot bytes."""

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.stack = []
        self.tables = 0
        self.sections = []
        self.header = None
        self.rows = []

    def fail(self, reason):
        raise ValueError(f"Villanova HTML line {self.getpos()[0]}: {reason}")

    def handle_starttag(self, tag, attrs):
        if not self.stack:
            if tag == "table":
                ids = [value for key, value in attrs if key == "id"]
                if "tbl" in ids:
                    self.tables += 1
                    if self.tables != 1 or ids != ["tbl"]:
                        self.fail("expected exactly one table id='tbl'")
                    self.stack.append(tag)
            return
        parent = self.stack[-1]
        if parent == "table" and tag in ("thead", "tbody"):
            self.sections.append(tag)
            if self.sections != ["thead", "tbody"][:len(self.sections)]:
                self.fail("expected one thead followed by one tbody")
        elif tag == "tr" and parent in ("thead", "tbody"):
            self.cells = []
        elif parent == "tr" and tag == ("th" if self.stack[1] == "thead" else "td"):
            if any(key in ("rowspan", "colspan") for key, _ in attrs):
                self.fail("rowspan and colspan are not allowed")
            self.cell = []
            self.kic_link = False
        elif tag == "a" and parent == "td" and not self.cells and not self.kic_link:
            if attrs and (len(attrs) != 1 or attrs[0][0] != "href" or attrs[0][1] is None):
                self.fail("KIC/EPIC link allows only an optional href")
            self.kic_link = True
        elif self.stack[1] == "thead" and parent in ("th", "a", "sub") and tag in ("a", "sub"):
            pass
        else:
            self.fail(f"unexpected <{tag}> inside <{parent}>")
        self.stack.append(tag)

    def handle_endtag(self, tag):
        if not self.stack:
            return
        if self.stack[-1] != tag:
            self.fail(f"unexpected closing </{tag}> inside <{self.stack[-1]}>")
        if tag in ("th", "td"):
            if tag == "td" and not self.cells and not self.kic_link:
                self.fail("KIC/EPIC cell requires exactly one link")
            self.cells.append("".join(self.cell))
        elif tag == "tr":
            if len(self.cells) != len(VILLANOVA_HEADER):
                self.fail(f"expected {len(VILLANOVA_HEADER)} cells per row, got {len(self.cells)}")
            if self.stack[1] == "thead":
                if self.header is not None or tuple(self.cells) != VILLANOVA_HEADER:
                    self.fail("unexpected headers")
                self.header = tuple(self.cells)
            else:
                self.rows.append(self.cells)
        self.stack.pop()

    def handle_data(self, data):
        if not self.stack:
            return
        if len(self.stack) >= 4 and self.stack[3] in ("td", "th"):
            if self.stack[-1] == "td" and not self.cells:
                self.fail("unexpected text outside the KIC/EPIC link")
            self.cell.append(data)
        elif data.strip():
            self.fail("unexpected text outside a table cell")

    def reject_markup(self, *_):
        if self.stack:
            self.fail("unexpected markup inside the table")

    handle_comment = handle_decl = unknown_decl = handle_pi = reject_markup
    handle_startendtag = handle_entityref = handle_charref = reject_markup

    def checked_rows(self, expected_rows):
        if self.tables != 1:
            self.fail("expected exactly one table id='tbl'")
        if self.stack or self.sections != ["thead", "tbody"] or self.header != VILLANOVA_HEADER:
            self.fail("incomplete table or missing headers")
        count = len(self.rows)
        if count != expected_rows:
            self.fail(f"row count {count} does not match the reviewed count {expected_rows}")

        seen = set()
        for i, cells in enumerate(self.rows, 1):
            def invalid(reason):
                raise ValueError(f"Villanova HTML body row {i}: {reason}")

            row = dict(zip(VILLANOVA_HEADER, cells, strict=True))
            if row["InCat"] != "True":
                invalid('InCat must be the literal "True"')
            flags = row["Flags"]
            tokens = tuple(flags[:-1].split(" ")) if flags else ()
            if flags and (not flags.endswith(" ") or any(flag not in VILLANOVA_FLAGS for flag in tokens)):
                invalid("unknown flag token or noncanonical flag spacing")
            for name in ("KIC/EPIC", "Mult"):
                if not re.fullmatch(r"[0-9]+", row[name]):
                    invalid(f"{name} must be an unsigned integer")
            kic = int(row["KIC/EPIC"])
            if kic == 0:
                invalid("KIC/EPIC must be positive")
            numeric = {}
            for name in VILLANOVA_HEADER[3:-1]:
                value = row[name]
                if value in VILLANOVA_SENTINELS.get(name, ()):
                    row[name] = None
                    continue
                if value == "" and name in VILLANOVA_REQUIRED_EPHEMERIS.values():
                    invalid(f"missing {name}: empty cell is not an allowed literal")
                if not VILLANOVA_NUMBER.fullmatch(value) or not math.isfinite(value_float := float(value)):
                    invalid(f"{name} must be finite numeric text")
                try:
                    numeric[name] = Decimal(value)
                except InvalidOperation:
                    invalid(f"{name} must be finite numeric text")
                if numeric[name] == -1:
                    invalid(f"unexpected -1 sentinel in {name}")
                if name in VILLANOVA_REQUIRED_EPHEMERIS.values() and value_float <= 0:
                    invalid(f"{name} must be positive")
                if name == "pdepth" and numeric[name] <= 0:
                    invalid("unrecognized nonpositive pdepth literal")
            key = kic, numeric["period"], numeric["bjd0"]
            if key in seen:
                invalid("duplicate (kic, period, bjd0)")
            seen.add(key)
            row["KIC/EPIC"] = str(kic)
            row.update({flag: str(flag in tokens) for flag in KEPLER_FLAGS})
            diagnostics = {name: row[name] for name in ("pdepth", "sdepth", "swidth", "morph")}
            yield ({name: row[selector] for name, selector in VILLANOVA_SELECTORS.items()}
                   | diagnostics | {"flag_tokens": tokens})


def read_villanova_html(path):
    digest, expected_rows = villanova_snapshot_pin()
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("Kepler Villanova snapshot SHA-256 does not match the reviewed pin")
    # Parse the same bytes that were hashed, without reopening or normalizing the file.
    parser = VillanovaTable()
    parser.feed(raw.decode("utf-8"))
    parser.close()
    return list(parser.checked_rows(expected_rows))


def tess_old_width_ok(pf, two_g, tolerance):
    """Superseded pre-LITAMD TESS dual-width check (retained for side-by-side receipt reporting only)."""
    return phase_width(pf) and phase_width(two_g) and abs(pf - two_g) / max(pf, two_g) <= tolerance


def normalized(key, ephemeris, astrometry, fmt, width, time_system, offset, counts, *,
               require_timing=True, width_2g=None):
    ra, dec = coordinates(astrometry, fmt)
    mag = number(ephemeris["mag"])
    epoch, period = (number(ephemeris[name]) for name in ("epoch", "period"))
    errors = tuple(number(ephemeris.get(name)) for name in ("epoch_error", "period_error"))
    if not position(ra, dec) or not math.isfinite(mag):
        counts["invalid_position_or_magnitude"] += 1
    elif (not math.isfinite(epoch) or not math.isfinite(period) or period <= 0
          or (width is not None and not phase_width(width))):
        counts["invalid_ephemeris_or_width"] += 1
    elif require_timing and not all(math.isfinite(x) and x > 0 for x in errors):
        counts["missing_or_invalid_timing_uncertainty"] += 1
    else:
        return Eclipse(key, ra, dec, mag, epoch, time_system, offset, period, *errors, width, width_2g=width_2g)
    return None


def read_kepler(files, spec, policy, counts, *, missing_ephemeris_rows=None, old_counts=None):
    path, layout = files["catalog"]
    flags = spec["flag_values"]
    true, false = set(flags["true"]), set(flags["false"])
    villanova = layout["format"] == VILLANOVA_FORMAT
    rows = (read_villanova_html(path) if villanova
            else list(columns(path, layout, FIELDS["kepler"]["catalog"])))
    multiplicity = Counter(token(row["id"]) for row in rows)
    if "" in multiplicity:
        raise ValueError(f"{path.name}: missing Kepler identifier")
    for row_number, row in enumerate(rows, 1):
        key = token(row["id"])
        counts["catalogue_rows"] += 1
        if old_counts is not None:
            old_counts["catalogue_rows"] += 1
        values = {name: token(row[name]) for name in ("in_catalog", *KEPLER_FLAGS)}
        if not set(values.values()) <= true | false:
            raise ValueError(f"{path.name}: unrecognized Kepler flag encoding for {key}")
        if villanova:
            reasons = [f"missing_{column}" for field, column in VILLANOVA_REQUIRED_EPHEMERIS.items()
                       if not token(row.get(field))]
            if reasons:
                counts.update(reasons)
                if old_counts is not None:
                    old_counts.update(reasons)
                if missing_ephemeris_rows is not None:
                    missing_ephemeris_rows.append(dict(body_row=row_number, reasons=reasons))
                continue
        if multiplicity[key] > 1:
            counts["ambiguous_within_catalogue"] += 1
            if old_counts is not None:
                old_counts["ambiguous_within_catalogue"] += 1
            continue
        if values["in_catalog"] not in true or any(values[f] in true for f in KEPLER_FLAGS):
            counts["kepler_flags"] += 1
            if old_counts is not None:
                old_counts["kepler_flags"] += 1
            continue
        # Amendment LITAMD point 3 (2026-12-09): Villanova bjd0 error is eclipse width, not a
        # timing sigma (Kirk et al. 2016, AJ 151, 68, Sect. III.5); Kepler enters presence-only.
        raw_width = number(row["width"])
        before = dict(counts)
        eclipse = normalized(key, row, row, spec["coordinate_format"], raw_width,
                             "BJD(TDB)", 2400000.0, counts, require_timing=False)
        if eclipse is None:
            if old_counts is not None:
                for k, v in counts.items():
                    if v > before.get(k, 0):
                        old_counts[k] += v - before.get(k, 0)
            continue
        yield eclipse


def read_tess(files, spec, policy, counts, *, old_counts=None):
    path, layout = files["catalog"]

    def identifier(row):
        tic, signal = token(row["id"]), token(row["signal_id"])
        return f"{tic}:{signal}" if tic and signal else None

    for key, row in keyed(columns(path, layout, FIELDS["tess"]["catalog"]), identifier):
        counts["catalogue_rows"] += 1
        if old_counts is not None:
            old_counts["catalogue_rows"] += 1
        pf, two_g, morph = (number(row[name]) for name in ("width_pf", "width_2g", "morphology"))
        old_width_ok = tess_old_width_ok(pf, two_g, policy["tess_width_relative_tolerance"])
        # Amendment LITAMD point 1 (2026-12-09): TESS windows use prim_width_pf alone; 2g/pf
        # cross-check removed as a construction error (Prsa et al. 2022, ApJS 258, 16, Sect. V).
        if not phase_width(pf):
            counts["tess_missing_or_invalid_width_pf"] += 1
            if old_counts is not None:
                old_counts["tess_width_disagreement"] += 1
            continue
        if not 0 <= morph < policy["tess_max_morphology"]:
            counts["tess_morphology"] += 1
            if old_counts is not None:
                old_counts["tess_morphology" if old_width_ok else "tess_width_disagreement"] += 1
            continue
        before = dict(counts)
        eclipse = normalized(key, row, row, spec["coordinate_format"], pf, "BJD(TDB)", 2457000.0, counts,
                             width_2g=two_g)
        if eclipse is None:
            if old_counts is not None:
                if not old_width_ok:
                    old_counts["tess_width_disagreement"] += 1
                else:
                    for k, v in counts.items():
                        if v > before.get(k, 0):
                            old_counts[k] += v - before.get(k, 0)
            continue
        yield eclipse


def ogle_id(value, *, short):
    raw = token(value)
    if short and re.fullmatch(r"[0-9]{1,5}", raw):
        return int(raw)
    match = re.fullmatch(r"OGLE-LMC-ECL-([0-9]{5})", raw)
    if not match:
        raise ValueError(f"Invalid OGLE-LMC-ECL identifier: {raw!r}")
    return int(match[1])


def hjd_offset(epochs, jd_range):
    """One convention must explain every epoch in the pinned ephemeris object."""
    lo, hi = jd_range
    fits = [offset for offset in (0.0, OGLE_REDUCED_OFFSET)
            if epochs and all(lo <= epoch + offset <= hi for epoch in epochs)]
    if len(fits) != 1:
        raise ValueError("Ambiguous OGLE HJD encoding: expected all full or all reduced HJD(UTC)")
    return fits[0]


def read_ogle(files, spec, policy, counts):
    wp, wl = files["widths"]
    ep, el = files["ephemerides"]
    cp, cl = files["coordinates"]
    timing_keys = {"epoch_error", "period_error"}
    ephemerides = dict(keyed(columns(ep, el, FIELDS["ogle"]["ephemerides"], optional=timing_keys),
                            lambda r: ogle_id(r["id"], short=False)))
    if timing_keys & el["columns"].keys() and not timing_keys <= el["columns"].keys():
        raise ValueError("OGLE timing columns must map both epoch and period errors or neither")
    offset = hjd_offset([number(row["epoch"]) for row in ephemerides.values()], policy["ogle_epoch_jd_range"])
    counts["ogle_hjd_offset_jd"] = offset
    astrometry = dict(keyed(columns(cp, cl, FIELDS["ogle"]["coordinates"]),
                            lambda r: ogle_id(r["id"], short=False)))
    for ident, width in keyed(columns(wp, wl, FIELDS["ogle"]["widths"]),
                              lambda r: ogle_id(r["id"], short=True)):
        counts["catalogue_rows"] += 1
        if not 1 <= ident <= 26121:
            counts["ogle_not_pre_gaia"] += 1
            continue
        if ident not in ephemerides or ident not in astrometry:
            counts["ogle_missing_join"] += 1
            continue
        ephemeris, coords = ephemerides[ident], astrometry[ident]
        if token(coords["subtype"]) not in policy["ogle_allowed_subtypes"]:
            counts["ogle_subtype"] += 1
            continue
        p3, p4 = number(width["period"]), number(ephemeris["period"])
        if period_ratio(p3, p4, policy["period_relative_tolerance"], False) is None:
            counts["ogle_iii_iv_period_disagreement"] += 1
            continue
        key = f"OGLE-LMC-ECL-{ident:05d}"
        eclipse = normalized(key, ephemeris, coords, spec["coordinate_format"], number(width["width"]),
                             "HJD(UTC)", offset, counts)
        if eclipse is not None:
            yield eclipse


def period_ratio(literature, comparison, tolerance, aliases):
    """Return the accepted comparison/literature integer or half-integer ratio."""
    if not all(math.isfinite(p) and p > 0 for p in (literature, comparison)):
        return None
    ratio = comparison / literature
    for target in ((1.0, 0.5, 2.0) if aliases else (1.0,)):
        if abs(ratio / target - 1) <= tolerance:
            return target
    return None


def read_ztf(files, spec, policy, counts):
    """Read pinned ZTF Chen et al. (2020) stage S4 rows (EA/EW) without fabricating widths or timing errors."""
    path, layout = files["s4_rows"]
    required = FIELDS["ztf"]["s4_rows"]
    optional = ("ztf_rmag",)
    if not isinstance(layout, dict) or set(layout) != {"format", "columns"}:
        raise ValueError(f"{path.name}: expected an explicit column layout")
    if layout["format"] != "parquet":
        rows = list(columns(path, layout, required, optional=optional))
    else:
        mapping = layout["columns"]
        if (not isinstance(mapping, dict) or not required <= mapping.keys()
                or mapping.keys() - required - set(optional)
                or any(not isinstance(v, str) or not v.strip() for v in mapping.values())
                or len(set(mapping.values())) != len(mapping)):
            raise ValueError(f"{path.name}: invalid or missing mapped columns")
        table = pq.read_table(path)
        header = table.schema.names
        missing = set(mapping.values()) - set(header)
        if missing or len(set(header)) != len(header):
            raise ValueError(f"{path.name}: missing mapped columns {sorted(missing)} or duplicate column names")
        sid_col = mapping["source_id"]
        if table.schema.field(sid_col).type != pa.int64() or table.column(sid_col).null_count != 0:
            raise ValueError(f"{path.name}: ZTF S4 source_id must be non-null signed int64")
        selected = table.select(list(mapping.values()))
        rows = [
            {key: raw[selector] for key, selector in mapping.items()}
            for raw in selected.to_pylist()
        ]
    seen_ids, seen_sids = set(), set()
    for row in rows:
        counts["catalogue_rows"] = counts.get("catalogue_rows", 0) + 1
        ztf_id = token(row["ztf_id"])
        if not ztf_id or ztf_id in seen_ids:
            raise ValueError(f"{path.name}: missing or duplicate ZTF identifier {ztf_id!r}")
        seen_ids.add(ztf_id)
        sid = row["source_id"]
        if type(sid) is not int or not 0 < sid < 2**63 or sid in seen_sids:
            raise ValueError(f"{path.name}: invalid or duplicate ZTF S4 source_id {sid!r}")
        seen_sids.add(sid)
        var_type = token(row["ztf_type"])
        if var_type not in ZTF_EB_TYPES:
            raise ValueError(f"{path.name}: ZTF S4 row {ztf_id} has invalid type {var_type!r}; expected EA or EW")
        ra, dec = coordinates(row, spec.get("coordinate_format", "degrees"))
        period, t0 = number(row["ztf_period_days"]), number(row["ztf_t0_hjd"])
        rmag = number(row.get("ztf_rmag"))
        if not position(ra, dec):
            counts["invalid_position_or_magnitude"] = counts.get("invalid_position_or_magnitude", 0) + 1
            continue
        if not (math.isfinite(period) and period > 0 and math.isfinite(t0)):
            counts["invalid_ephemeris_or_width"] = counts.get("invalid_ephemeris_or_width", 0) + 1
            continue
        yield Eclipse(
            catalogue_id=ztf_id, ra=ra, dec=dec, mag=rmag, epoch=t0,
            time_system="HJD(unknown)", offset_jd=ZTF_HJD_OFFSET_JD,
            period=period, epoch_error=math.nan, period_error=math.nan,
            width=None, truth_type=var_type, gaia_source_id=sid,
        )


ADAPTERS = {"kepler": read_kepler, "tess": read_tess, "ztf": read_ztf, "ogle": read_ogle}
