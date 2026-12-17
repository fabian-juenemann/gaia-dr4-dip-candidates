"""Pinned public inputs and parsers shared by snapshot ingestion and novelty."""

import csv
from dataclasses import dataclass
import gzip
import io
import math
import re
import zipfile

from astropy.io import ascii

from .calibration.literature_adapters import VILLANOVA_SNAPSHOT_SHA256, read_villanova_html


IOP = "https://content.cld.iop.org/journals/0067-0049/279/2/50/revision1/"
DRIVE = "https://drive.usercontent.google.com/download?export=download&confirm=t&id="
OGLE = "https://www.astrouw.edu.pl/ogle/ogle4/OCVS/"
ESA = "https://cdn.gea.esac.esa.int/Gaia/gdr3/Variability/"
ASAS = "https://asas-sn.osu.edu/variables"
VILLANOVA_LANDING = "https://keplerebs.villanova.edu/"
# Kirk et al. (2016), AJ 151, 68, arXiv:1512.08830 abstract (opened 2026-12-10T15:51Z): "The total number of
# identified eclipsing and ellipsoidal binary systems in the Kepler field of view has increased to 2878".
# The sealed Villanova export below has 2,920 rows; it is not the published table.
KEPLER_KIRK_2016_PUBLISHED_ROWS = 2_878
# Rule 28 / FP13: the sealed Kepler bytes are the verified bucket copy pinned in
# cat1/calibration/literature_adapters.py (VILLANOVA_SNAPSHOT_SHA256, VILLANOVA_ROWS; receipt
# receipt_kepler_retry.txt: HTTP 200, 2,574,673 bytes, 2026-12-07T11:23:13Z). The second URI is the
# lit20261210 copy; extkep1 streamed it on 2026-12-10 and measured the same SHA-256. Both are rechecked at seal time.
KEPLER_VILLANOVA_COPIES = (
    "v1_release/snapshots/literature_raw_20261207/kepler_villanova_html_all.html#1796642595076861",
    "v1_release/snapshots/literature/lit20261210/kepler.html#1796899592716926",
)
KEPLER_VILLANOVA_RECEIPT = "v1_release/snapshots/literature_raw_20261207/receipt_kepler_retry.txt#1796642596759180"
KEPLER_VILLANOVA_RECEIPT_SHA256 = "bea988cbc14b0c79541dbb5634ce3855919c86deaf4dbfa276991ca781eb9e1b"
KEPLER_VILLANOVA_CAPTURED_UTC = "2026-12-07T11:23:13Z"  # The capture request is REVIEWED_KEPLER_EXPORT in cloud/calibration_inputs_job.py.
# Rule 11 / 28: Villanova Kepler EB Catalog help page https://keplerebs.villanova.edu/about, section
# "The Online Catalog", opened 2026-12-10T15:49Z (SHA-256 of the page 6ee5ff54...767a, research/extkep1_report.md):
# "In Catalog - whether the entry is currently included in the EB catalog (as opposed to being a blend, planet,
# or pulsator that has since been removed)"; "FP - False Positive (reason for not being in catalog)";
# "Pl - Planet (reason for not being in catalog)"; "L - Long (reason for not being in catalog)";
# "UNC - Uncertain whether the target is an EB". Rows with these flags have no established EB membership, so
# they give a record without a variability designation (a null with reason, docs/PREREGISTRATION.md:531-533).
VILLANOVA_NOT_ESTABLISHED = frozenset(("FP", "Pl", "L", "UNC"))
# ZTF Chen 2020 own copy (extchk1_report.md A5): MD5 equal to the Zenodo pin below; receipt.txt in the same
# prefix: "downloaded 2026-12-07T13:18:16Z from https://zenodo.org/api/records/3886372/files/Table2.txt.zip/content".
ZTF_TABLE2_COPY = "v1_release/archival/ztf/zenodo3886372/Table2.txt.zip#1796649498195750"
CC_BY = "https://creativecommons.org/licenses/by/4.0/"

# Defensive decompression ceiling for Chen et al. (2020) Table2.txt.zip (~65 MB zipped, ~175 MB raw).
# Rule 28: no upstream uncompressed cap documented (searched Zenodo 3886372 record.json and
# Chen et al. 2020 ApJS 249, 18 on 2026-12-07; chosen after seeing DR4 data as I/O safety bound).
ZTF_MAX_UNZIPPED_BYTES = 1_000_000_000
# Exact 11 periodic variable classes published in Chen et al. (2020), ApJS 249, 18, Zenodo 3886372 Table2.txt.
ZTF_CHEN_2020_TYPES = frozenset((
    "EW", "EA", "SR", "BYDra", "RSCVN", "RR", "DSCT", "RRc", "Mira", "CEP", "CEPII",
))
# Pinned 27-column schema of Chen et al. (2020) Table 2 (Zenodo 3886372 Table2.txt).
# Rule 28 parse-rule provenance:
# - Header format: CDS ReadMe byte-by-byte table, Table2.txt header lines 5-31
#   (pinned in research/ztf_table2_header_excerpt_20261208.txt, SHA-256
#   53a0b35e0dc983638288c6f6d4684a38afdd09767877a8189e36e3389c026667), including the
#   documented upstream "145-138" typo on line 18 (Num_r).
# - Data-row whitespace-token rule: archived 2026-12-08 full-file layout and 27-column
#   validation measurement in research/ztf_table2_layout_20261208.md (SHA-256
#   e7410c186a535107fadcaf38411f55db662c1c505fd5cf75c855256ce2b09c6a).
ZTF_TABLE2_COLUMNS = (
    (1, 22, "ID"),
    (24, 29, "SourceID"),
    (31, 39, "RAdeg"),
    (41, 49, "DEdeg"),
    (51, 62, "Per"),
    (64, 68, "R21"),
    (70, 74, "phi21"),
    (76, 88, "T_0"),
    (90, 95, "gmag"),
    (97, 102, "rmag"),
    (104, 115, "Per_g"),
    (117, 129, "Per_r"),
    (131, 133, "Num_g"),
    (135, 138, "Num_r"),
    (140, 144, "R21_g"),
    (146, 150, "R21_r"),
    (152, 156, "phi21_g"),
    (158, 162, "phi21_r"),
    (164, 168, "R^2_g"),
    (170, 174, "R^2_r"),
    (176, 180, "Amp_g"),
    (182, 186, "Amp_r"),
    (188, 194, "log(FAP_g)"),
    (196, 202, "log(FAP_r)"),
    (204, 211, "Type"),
    (213, 217, "Delta_min_g"),
    (219, 223, "Delta_min_r"),
)
# Declared CDS ReadMe column format codes from Table2.txt header lines 5-31.
ZTF_TABLE2_FORMATS = {
    "ID": "A22",
    "SourceID": "I6",
    "RAdeg": "F9.5",
    "DEdeg": "F9.5",
    "Per": "F12.7",
    "R21": "F5.3",
    "phi21": "F5.3",
    "T_0": "F13.7",
    "gmag": "F6.3",
    "rmag": "F6.3",
    "Per_g": "F12.7",
    "Per_r": "F12.7",
    "Num_g": "I3",
    "Num_r": "I3",
    "R21_g": "F5.3",
    "R21_r": "F5.3",
    "phi21_g": "F5.3",
    "phi21_r": "F5.3",
    "R^2_g": "F5.3",
    "R^2_r": "F5.3",
    "Amp_g": "F5.3",
    "Amp_r": "F5.3",
    "log(FAP_g)": "F7.3",
    "log(FAP_r)": "F7.3",
    "Type": "A8",
    "Delta_min_g": "F5.3",
    "Delta_min_r": "F5.3",
}
# Zenodo 3886372 Table2.txt header has a known published typo "145-138" on the unused Num_r line
# instead of "135-138"; accept only those two ranges for Num_r while enforcing exact header
# declarations on all other 26 columns.
_ZTF_NUM_R_ALLOWED_RANGES = frozenset(((135, 138), (145, 138)))
_ZTF_HEADER_ROW_RE = re.compile(r"^\s*(\d+)-\s*(\d+)\s+(\S+)\s+(\S+)\s+(\S+)(?:\s+.*)?$")
_ZTF_HEADER_RULE_RE = re.compile(rb"^-{10,}$")
_ZTF_INT_RE = re.compile(r"^[+-]?[0-9]+$")
_ZTF_FLOAT_RE = re.compile(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$")
_ZTF_MAG_LABELS = frozenset(("gmag", "rmag"))
_ZTF_NONFINITE_MAG_TOKENS = frozenset(("nan", "+nan", "-nan", "inf", "+inf", "-inf"))
_ZTF_EXTRACTED_LABELS = ("ID", "SourceID", "RAdeg", "DEdeg", "Per", "T_0", "gmag", "rmag", "Type")


@dataclass(frozen=True)
class ZtfTable2Column:
    index: int
    start: int
    end: int
    label: str
    fmt: str = ""


@dataclass(frozen=True)
class Asset:
    name: str
    url: str | None
    size: int | None = None
    rows: int | None = None
    md5: str | None = None
    # Own bucket copies ("key#generation"), read instead of a download; all must match the content pins.
    bucket: tuple = ()
    sha256: str | None = None
    captured_utc: str | None = None
    capture_url: str | None = None


@dataclass(frozen=True)
class Survey:
    version: str
    landing: str
    citation: str
    terms: str
    limit: int
    rows: int
    files: tuple
    footprint: str = "Published survey selection"


def ogle_files(*regions):
    return tuple(Asset(f"{region}/{name}", f"{OGLE}{region}/ecl/{name}")
                 for region in regions for name in ("ident.dat", "ecl.dat", "ell.dat", "README"))


SURVEYS = {
    "tess_eb_kostov_2025": Survey("ApJS 279, 50 revision 1 Tables 3 and 4",
        "https://doi.org/10.3847/1538-4365/ade2d8", "Kostov et al. (2025), ApJS 279, 50",
        CC_BY, 2_312_445, 10_001, tuple(Asset(f"apjsade2d8t{n}_mrt.txt", f"{IOP}apjsade2d8t{n}_mrt.txt", size, rows)
                                        for n, size, rows in ((3, 2_002_473, 7_936), (4, 309_972, 2_065)))),
    "tess_eb_prsa_2022": Survey("TESS-EBs v1.0, sectors 1 to 26", "https://archive.stsci.edu/hlsp/tess-ebs",
        "Prsa et al. (2022), ApJS 258, 16, 10.3847/1538-4365/ac324a; 10.17909/t9-9gm4-fx30",
        CC_BY, 1_898_138, 4_584, (Asset("hlsp_tess-ebs_tess_lcf-ffi_s0001-s0026_tess_v1.0_cat.csv",
        "https://archive.stsci.edu/hlsps/tess-ebs/hlsp_tess-ebs_tess_lcf-ffi_s0001-s0026_tess_v1.0_cat.csv",
        1_898_138, 4_584),)),
    "ztf_periodic_chen_2020": Survey("Zenodo v1 Table 2", "https://zenodo.org/records/3886372",
        "Chen et al. (2020), ApJS 249, 18, 10.3847/1538-4365/ab9cae",
        CC_BY, 65_000_000, 781_602, (Asset("Table2.txt.zip", "https://zenodo.org/records/3886372/files/Table2.txt.zip",
        63_989_551, rows=781_602, md5="24dd4cf138a2687901d64b2d029cc624", bucket=(ZTF_TABLE2_COPY,),
        captured_utc="2026-12-07T13:18:16Z",
        capture_url="https://zenodo.org/api/records/3886372/files/Table2.txt.zip/content"),)),
    "asassn_g_christy_2023": Survey("Catalogue X g band", ASAS,
        "Christy et al. (2023), MNRAS 519, 5271, 10.1093/mnras/stac3801",
        ASAS + " (attribution, redistribution not established)", 165_340_104, 378_861,
        (Asset("asassn_variables_x.csv", DRIVE + "1TFVADCYmlsRiFAfQdTlvnM02snlYjSFF", 165_337_636, 378_861),
         Asset("ASASSN_catalog_X_README.txt", DRIVE + "1x4mHm8zQOoVJcV1FHCn0CTsUAJ4idbyE", 2_468))),
    "asassn_v_avsd": Survey("AVSD full V band", ASAS,
        "Jayasinghe et al. (2018), MNRAS 477, 3145; retain row references",
        ASAS + " (attribution, redistribution not established)", 541_282_135, 687_695,
        (Asset("asassn_catalog_full.csv", DRIVE + "136bTIHxANp9C2WxizkST-lJ4eWNzkE7N", 541_282_135),)),
    "kepler_eb_villanova": Survey("Villanova Kepler EB Catalog html_all export (site last update 2019-08-08), "
        "2,920 rows, captured 2026-12-07T11:23:13Z", VILLANOVA_LANDING,
        "Villanova Kepler Eclipsing Binary Catalog, online export captured 2026-12-07 (2,920 rows, receipt "
        "receipt_kepler_retry.txt); catalogue paper Kirk et al. (2016), AJ 151, 68, 10.3847/0004-6256/151/3/68 "
        "(2,878 systems; the export is not the published table)",
        # technical: 2,600,000 bytes bounds 2,574,673 + 244 pinned bytes; exceeding it stops the job, never writes a value.
        VILLANOVA_LANDING + " (Villanova redistribution not established)", 2_600_000, 2_920,
        (Asset("kepler.html", None, 2_574_673, 2_920, sha256=VILLANOVA_SNAPSHOT_SHA256,
               bucket=KEPLER_VILLANOVA_COPIES, captured_utc=KEPLER_VILLANOVA_CAPTURED_UTC),
         Asset("receipt_kepler_retry.txt", None, 244, sha256=KEPLER_VILLANOVA_RECEIPT_SHA256,
               bucket=(KEPLER_VILLANOVA_RECEIPT,), captured_utc=KEPLER_VILLANOVA_CAPTURED_UTC)),
        "Original Kepler field only"),
    "ogle_eb_milky_way_2026": Survey("OCVS November 2026", OGLE,
        "Soszynski et al. (2026), Acta Astron. 76, arXiv:2611.25024",
        OGLE + " (citation required, redistribution not established)", 233_428_663, 1_330_024,
        ogle_files("blg", "gd"), "OGLE Galactic bulge and disk fields only"),
    "ogle_eb_magellanic_2024": Survey("OCVS 2024", OGLE,
        "Glowacki et al. (2024), Acta Astron. 74, 241, arXiv:2503.15596",
        OGLE + " (citation required, redistribution not established)", 13_088_245, 75_400,
        ogle_files("lmc", "smc"), "OGLE LMC and SMC fields only"),
}
for table, citation, size, count in (
    ("vari_eclipsing_binary", "Mowlavi et al. (2023), A&A 674, A16, 10.1051/0004-6361/202245330",
     345_421_369, 2_184_477),
    ("vari_classifier_result", "Rimoldini et al. (2023), A&A 674, A14, 10.1051/0004-6361/202245591",
     151_327_067, 9_976_881),
):
    SURVEYS[f"gaia_dr3_{table}"] = Survey("Gaia DR3", ESA + table + "/", citation,
        "https://www.cosmos.esa.int/web/gaia-users/license (CC BY-NC 3.0 IGO, ESA/Gaia/DPAC)",
        size, count, ())

# Release scope of the external snapshot index (owner page 2026-12-10g, PAUSE = (a),
# research/owner_answer_20261210_page_g_rennen.txt: staging of ASAS-SN (Christy 2023, AVSD) and OGLE (MW 2026,
# MC 2024) pauses until after the upload; "ASAS-SN and OGLE are then missing in v1.0.0 (left empty with a reason)").
# These slugs are neither downloaded nor staged; the index carries NOT_STAGED_RELEASE_V1 for each, and novelty
# never treats them as checked (rule 16: no star becomes NO_RECORD_FOUND while one of them is unchecked).
NOT_STAGED_RELEASE_V1 = "NOT_STAGED_RELEASE_V1"
RELEASE_V1_EXCLUSION_SOURCE = "research/owner_answer_20261210_page_g_rennen.txt"
RELEASE_V1_EXCLUSION_REASON = "excluded from release v1.0.0, staged in a later version"
RELEASE_V1_EXCLUDED = ("asassn_g_christy_2023", "asassn_v_avsd", "ogle_eb_milky_way_2026", "ogle_eb_magellanic_2024")


def not_staged_entry(slug):
    """The exact index entry for a slug excluded from release v1.0.0."""
    if slug not in RELEASE_V1_EXCLUDED:
        raise ValueError(f"{slug} is not excluded from release v1.0.0")
    return dict(status=NOT_STAGED_RELEASE_V1, reason=RELEASE_V1_EXCLUSION_REASON,
                owner_source=RELEASE_V1_EXCLUSION_SOURCE, decision="page 2026-12-10g, PAUSE = (a)")


def split_index(index):
    """Split a snapshot index into staged and not staged slugs; refuse any entry outside the release scope."""
    if index.keys() != SURVEYS.keys():
        raise ValueError("External catalogue index does not cover the planned intake")
    staged, not_staged = {}, {}
    for slug, item in index.items():
        if slug in RELEASE_V1_EXCLUDED:
            if item != not_staged_entry(slug):
                raise ValueError(f"Excluded catalogue {slug} must be {NOT_STAGED_RELEASE_V1} in release v1.0.0")
            not_staged[slug] = item
        elif not isinstance(item, dict) or "status" in item:
            raise ValueError(f"Catalogue {slug} is in the release scope and must be staged")
        else:
            staged[slug] = item
    return staged, not_staged


def colnames(names):
    keys = [re.sub(r"[^a-z0-9]", "", n.lower()) for n in names]
    if len(set(keys)) != len(keys):
        raise ValueError("Duplicate catalogue column")
    return dict(zip(keys, names, strict=True))


def require(columns, *keys):
    for key in keys:
        if key in columns:
            return columns[key]
    raise ValueError(f"No documented column among {keys}")


def dr3_id(value):
    text = str(value).strip()
    if text in ("", "0", "-1", "NA", "nan", "--"):
        return None
    if not re.fullmatch(r"[1-9][0-9]*", text) or int(text) >= 2**63:
        raise ValueError("Invalid signed int64 Gaia DR3 ID")
    return int(text)


def position(ra, dec):
    ra, dec = float(ra), float(dec)
    if not (0 <= ra <= 360 and -90 <= dec <= 90):
        raise ValueError("Invalid ICRS coordinate")
    return ra % 360, dec


def coordinate_row(identifier, ra, dec, kind, mapped=None):
    identifier = str(identifier).strip()
    if not identifier or identifier == "--":
        raise ValueError("Empty survey identifier")
    ra, dec = position(ra, dec)
    return identifier, ra, dec, kind, mapped


def csv_rows(slug, path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        cols = colnames(reader.fieldnames or [])
        if slug.startswith("asassn"):
            key, ra, dec = (require(cols, "id", "asassnid", "asassnname"),
                            require(cols, "raj2000"), require(cols, "dej2000"))
            mapped = cols.get("edr3sourceid")
            if slug == "asassn_g_christy_2023" and mapped is None:
                raise ValueError("ASAS-SN X lacks documented EDR3_source_id")
            kind = require(cols, "mlclassification", "variabletype", "vartype", "type", "class")
        else:
            key = require(cols, "tessid", "ticid") if slug.startswith("tess") else require(cols, "kic", "kicepic", "keplerid")
            ra = require(cols, "ra", "keplerra", "raj2000")
            dec = require(cols, "dec", "keplerdec", "dej2000", "decl")
            mapped, kind = None, None
        signal = cols.get("signalid") if slug.startswith("tess") else None
        for row in reader:
            if None in row or None in row.values():
                raise ValueError("Malformed catalogue CSV record")
            classification = row[kind] if kind else "EB"
            if signal and row[signal].strip():
                classification += f" (signal {row[signal].strip()})"
            yield coordinate_row(row[key], row[ra], row[dec], classification,
                                 dr3_id(row[mapped]) if mapped else None)


def mrt_rows(path):
    table = ascii.read(path, format="mrt", guess=False)
    cols = colnames(table.colnames)
    key = require(cols, "ticid", "tic")
    ra, dec = require(cols, "ra", "radeg", "raj2000"), require(cols, "dec", "dedeg", "dej2000", "decl")
    for row in table:
        yield coordinate_row(row[key], row[ra], row[dec], "EB")


def parse_ztf_table2_header(header_lines):
    """Parse and validate Chen et al. (2020) Table 2 CDS ReadMe column header."""
    parsed = []
    for line in header_lines:
        match = _ZTF_HEADER_ROW_RE.match(line)
        if match:
            start, end, fmt, _units, label = match.groups()
            parsed.append(ZtfTable2Column(len(parsed), int(start), int(end), label, fmt))
    expected_labels = tuple(label for _, _, label in ZTF_TABLE2_COLUMNS)
    actual_labels = tuple(col.label for col in parsed)
    if actual_labels != expected_labels:
        raise ValueError(
            f"Invalid ZTF Table 2 header column sequence: expected {len(expected_labels)} columns, got {len(actual_labels)}"
        )
    by_label = {}
    for col, (exp_start, exp_end, exp_label) in zip(parsed, ZTF_TABLE2_COLUMNS, strict=True):
        exp_fmt = ZTF_TABLE2_FORMATS[exp_label]
        if col.fmt != exp_fmt:
            raise ValueError(
                f"Invalid ZTF Table 2 header format for {exp_label}: expected {exp_fmt}, got {col.fmt}"
            )
        if exp_label == "Num_r":
            if (col.start, col.end) not in _ZTF_NUM_R_ALLOWED_RANGES:
                raise ValueError(f"Invalid ZTF Table 2 header byte range for Num_r: {col.start}-{col.end}")
            col = ZtfTable2Column(col.index, exp_start, exp_end, exp_label, exp_fmt)
        elif (col.start, col.end) != (exp_start, exp_end):
            raise ValueError(
                f"Invalid ZTF Table 2 header byte range for {exp_label}: "
                f"expected {exp_start}-{exp_end}, got {col.start}-{col.end}"
            )
        by_label[col.label] = col
    return by_label


def _validate_ztf_token(col, token, lineno):
    """Validate one ZTF Table 2 whitespace token against its declared CDS format (A, I, F)."""
    kind = col.fmt[:1]
    if kind == "A":
        if col.label == "ID" and not token.startswith("ZTFJ"):
            raise ValueError(f"Malformed ZTF Table2 record at line {lineno}: invalid ID {token!r}")
        if col.label == "Type" and token not in ZTF_CHEN_2020_TYPES:
            raise ValueError(f"Unexpected ZTF variable type {token!r} at line {lineno}")
        return token
    if kind == "I":
        if not _ZTF_INT_RE.fullmatch(token):
            raise ValueError(
                f"Invalid ZTF Table2 {col.fmt} integer token for {col.label} at line {lineno}: {token!r}"
            )
        int(token)
        return token
    if kind == "F":
        if _ZTF_FLOAT_RE.fullmatch(token):
            val = float(token)
            if math.isfinite(val) or col.label in _ZTF_MAG_LABELS:
                return token
            raise ValueError(
                f"Non-finite ZTF Table2 {col.fmt} value for {col.label} at line {lineno}: {token!r}"
            )
        if col.label in _ZTF_MAG_LABELS and token.lower() in _ZTF_NONFINITE_MAG_TOKENS:
            return token
        raise ValueError(
            f"Invalid ZTF Table2 {col.fmt} numeric token for {col.label} at line {lineno}: {token!r}"
        )
    raise ValueError(f"Unsupported ZTF Table2 format {col.fmt!r} for {col.label} at line {lineno}")


def iter_ztf_table2_rows(source):
    """Stream validated rows from Chen et al. (2020) Table2.txt.zip by header-ordered whitespace tokens."""
    with zipfile.ZipFile(source) as archive:
        members = [entry for entry in archive.infolist() if not entry.is_dir()]
        if (len(members) != 1 or members[0].filename != "Table2.txt"
                or members[0].file_size > ZTF_MAX_UNZIPPED_BYTES):
            raise ValueError(f"Unexpected ZTF Table2 ZIP inventory: {[m.filename for m in members]}")
        with archive.open(members[0]) as raw:
            # Header state machine (AAS/CDS 4-rule MRT header), independent of data row tokens:
            # 0 = title before rule 1; 1 = column banner before rule 2;
            # 2 = CDS ReadMe schema lines before rule 3; 3 = notes/blank before rule 4; 4 = data rows.
            state = 0
            banner_lines = []
            schema_lines = []
            cols = None
            all_cols = None
            extracted_indices = None
            expected_ncols = len(ZTF_TABLE2_COLUMNS)
            yielded = 0

            for lineno, raw_entry in enumerate(raw, 1):
                if lineno == 1:
                    raw_entry = raw_entry.removeprefix(b"\xef\xbb\xbf")
                raw_line = raw_entry.rstrip(b"\r\n")
                if state < 4:
                    stripped = raw_line.strip()
                    is_rule = bool(_ZTF_HEADER_RULE_RE.fullmatch(stripped))
                    if state == 0:
                        if is_rule:
                            state = 1
                    elif state == 1:
                        if is_rule:
                            banner_text = " ".join(banner_lines)
                            if "Bytes" not in banner_text or "Label" not in banner_text:
                                raise ValueError("Invalid ZTF Table 2 header: missing Bytes/Label banner")
                            state = 2
                        else:
                            try:
                                banner_lines.append(raw_line.decode("ascii"))
                            except UnicodeDecodeError as exc:
                                raise ValueError(f"Non-ASCII ZTF Table 2 header at line {lineno}") from exc
                    elif state == 2:
                        if is_rule:
                            cols = parse_ztf_table2_header(schema_lines)
                            all_cols = tuple(cols[lbl] for _, _, lbl in ZTF_TABLE2_COLUMNS)
                            extracted_indices = tuple(cols[lbl].index for lbl in _ZTF_EXTRACTED_LABELS)
                            state = 3
                        else:
                            try:
                                schema_lines.append(raw_line.decode("ascii"))
                            except UnicodeDecodeError as exc:
                                raise ValueError(f"Non-ASCII ZTF Table 2 header at line {lineno}") from exc
                    elif state == 3:
                        if is_rule:
                            state = 4
                    continue

                if not raw_line:
                    continue
                try:
                    line = raw_line.decode("ascii")
                except UnicodeDecodeError as exc:
                    raise ValueError(f"Non-ASCII ZTF Table2 record at line {lineno}") from exc
                tokens = line.split()
                if len(tokens) != expected_ncols:
                    raise ValueError(
                        f"Malformed ZTF Table2 record at line {lineno}: "
                        f"expected {expected_ncols} tokens, got {len(tokens)}"
                    )
                for col, tok in zip(all_cols, tokens, strict=True):
                    _validate_ztf_token(col, tok, lineno)
                yielded += 1
                yield (lineno, *(tokens[idx] for idx in extracted_indices))
            if state < 4 or cols is None:
                raise ValueError("Invalid ZTF Table 2 header: incomplete 4-rule byte-by-byte header")
            if yielded == 0:
                raise ValueError("ZTF Table2.txt contains no ZTFJ data rows")


def ztf_rows(path):
    for _lineno, ztf_id, _sid, ra, dec, _per, _t0, _gmag, _rmag, var_type in iter_ztf_table2_rows(path):
        yield coordinate_row(ztf_id, ra, dec, var_type)


def ogle_rows(directory):
    types = {}
    for name in ("ecl", "ell"):
        with (directory / (name + ".dat")).open(encoding="ascii") as stream:
            for line in stream:
                if not line.strip():
                    continue
                key = line.split()[0]
                if not key.startswith("OGLE-") or key in types:
                    raise ValueError("Missing or repeated OGLE classification ID")
                types[key] = name
    with (directory / "ident.dat").open("rb") as stream:
        for line in stream:
            if not line.strip():
                continue
            fields = line[:24].decode("ascii").split()
            integers = (line[24:26], line[27:29], line[37:39], line[40:42])
            sign = line[36:37]
            if (len(line.rstrip(b"\r\n")) < 47 or not fields or fields[0] not in types
                    or not all(field.isdigit() for field in integers)
                    or any(line[i:i + 1] not in (b":", b" ") for i in (26, 29, 35, 39, 42))
                    or sign not in (b"+", b"-")):
                raise ValueError("Unjoined or invalid OGLE identity")
            key = fields[0]
            h, m, d, dm = map(int, integers)
            s, ds = float(line[30:35]), float(line[43:47])
            if not (0 <= h < 24 and 0 <= m < 60 and 0 <= s < 60
                    and 0 <= d <= 90 and 0 <= dm < 60 and 0 <= ds < 60):
                raise ValueError("Unjoined or invalid OGLE identity")
            yield coordinate_row(key, 15 * (h + m / 60 + s / 3600),
                                 (-1 if sign == b"-" else 1) * (d + dm / 60 + ds / 3600), types.pop(key))
    if types:
        raise ValueError("OGLE classifications lack ident.dat rows")


def gaia_rows(slug, path):
    with gzip.open(path, "rt", encoding="ascii", newline="") as stream:
        reader = csv.DictReader((line for line in stream if not line.startswith("#")), strict=True)
        columns = colnames(reader.fieldnames or [])
        key = require(columns, "sourceid")
        classifier = slug.endswith("classifier_result")
        kind = require(columns, "bestclassname") if classifier else None
        if classifier:
            model, score = require(columns, "classifiername"), require(columns, "bestclassscore")
        else:
            require(columns, "frequency")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError("Malformed Gaia DR3 CSV record")
            sid = dr3_id(row[key])
            if sid is None:
                raise ValueError("Missing Gaia DR3 source_id")
            if classifier and (not row[model] or not row[kind] or not math.isfinite(float(row[score]))):
                raise ValueError("Invalid Gaia DR3 classifier result")
            yield str(sid), None, None, row[kind] if classifier else "EB", sid


def villanova_rows(path):
    """One record per export row; rows without established membership carry no designation (kind None)."""
    for row in read_villanova_html(path):
        established = not VILLANOVA_NOT_ESTABLISHED.intersection(row["flag_tokens"])
        kind = "EB" if established else None
        if row["ra"] is None or row["dec"] is None:
            # Missing stays missing: no position to match; counted as no_position in the snapshot row checks.
            yield row["id"], None, None, kind, None
        else:
            yield coordinate_row(row["id"], row["ra"], row["dec"], kind)


def records(slug, path):
    if slug.startswith("kepler_"):
        return villanova_rows(path)
    if slug.startswith("ogle_"):
        return ogle_rows(path)
    if slug.startswith("gaia_dr3_"):
        return gaia_rows(slug, path)
    if slug.startswith("ztf_"):
        return ztf_rows(path)
    if path.suffix == ".txt":
        return mrt_rows(path)
    return csv_rows(slug, path)


def data_locations(slug, root, names):
    if slug.startswith("ogle_"):
        return sorted({root / name.split("/")[0] for name in names})
    return [root / name for name in sorted(names)
            if name.endswith((".csv", "_mrt.txt", ".zip", ".csv.gz", ".html"))]
