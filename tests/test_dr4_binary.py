"""Descriptive Gaia DR4 binary columns (ebcol1): per-star logic, fail-closed reads, descriptive-only guard."""

import os
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import dr4_binary as b, fetch_bucket


ROOT = Path(__file__).resolve().parents[1]
REALDATA = Path(os.environ.get("EBCOL1_REALDATA_DIR", "/work/realdata/ebcol1"))
# Synthetic IDs above 2**53 so a float round trip would merge them.
S = tuple(2**53 + 1 + i for i in range(4))


def table(columns, rows):
    return pa.Table.from_pylist(rows, schema=pa.schema(columns))


def products(veb=(), nss=(), vcr=(), gs=None):
    i64, txt = pa.int64(), pa.string()
    return (
        table([("source_id", i64), ("frequency", pa.float64())], [dict(source_id=s, frequency=f) for s, f in veb]),
        table([("source_id", i64), ("solution_type", txt)], [dict(source_id=s, solution_type=k) for s, k in nss]),
        table([("source_id", i64), ("classifier_name", txt), ("classifier_best_class_name", txt)],
              [dict(source_id=s, classifier_name=c, classifier_best_class_name=k) for s, c, k in vcr]),
        table([("source_id", i64), ("astrometry_origin", txt)],
              [dict(source_id=s, astrometry_origin="all_source_astrometry") for s in (S if gs is None else gs)]),
    )


def test_per_star_columns_and_union():
    """Constructed (C): one source per branch of the union."""
    out = b.per_star(list(S), *products(
        veb=[(S[0], 0.25), (S[3], None)],
        nss=[(S[1], "SB1"), (S[1], "EclipsingBinary"), (S[1], "SB1")],
        vcr=[(S[2], "Ovr", "LPV"), (S[2], "OvrCv", "ECL"), (S[3], "Ovr", None)],
    )).to_pylist()
    assert [r["source_id"] for r in out] == list(S)
    assert out[0]["gaia_dr4_veb"] and out[0]["gaia_dr4_veb_period_d"] == 4.0
    assert out[1]["gaia_dr4_nss_solution_types"] == "EclipsingBinary;SB1" and not out[1]["gaia_dr4_veb"]
    assert out[2]["gaia_dr4_vcr_ecl"] and out[2]["gaia_dr4_nss_solution_types"] is None
    assert out[3]["gaia_dr4_veb"] and out[3]["gaia_dr4_veb_period_d"] is None
    assert [r["gaia_dr4_known_binary_any"] for r in out] == [True, True, True, True]
    none = b.per_star([S[0]], *products()).to_pylist()[0]
    assert not none["gaia_dr4_known_binary_any"] and none["gaia_dr4_astrometry_origin"] == "all_source_astrometry"


@pytest.mark.parametrize("parts, error", [
    (dict(gs=S[1:]), fetch_bucket.Unavailable),
    (dict(veb=[(S[0], 0.5), (S[0], 0.25)]), ValueError),
])
def test_per_star_fails_closed(parts, error):
    """A source missing from GaiaSource or with two VEB periods never yields a quiet value."""
    with pytest.raises(error):
        b.per_star(list(S), *products(**parts))


def test_read_product_raises_for_a_source_without_indexed_region():
    """R3: a staged index that does not cover a source must stop the step, not report "not in table"."""
    class Index:
        regions = {"zzzz": []}

    class Arch:
        def index(self, product):
            return Index()

    with pytest.raises(fetch_bucket.Unavailable, match="No indexed"):
        b.read_product(Arch(), "VariEclipsingBinary", [S[0]])


def test_load_fails_closed_for_missing_file_and_missing_source(tmp_path):
    path = tmp_path / b.OUT_FILE
    with pytest.raises(ValueError, match="not built"):
        b.load(path, {S[0]})
    pq.write_table(b.per_star([S[0]], *products()), path)
    assert b.load(path, {S[0]})[S[0]]["gaia_dr4_veb"] is False
    with pytest.raises(ValueError, match="lack Gaia DR4 binary columns"):
        b.load(path, {S[0], S[1]})


NAMES = re.compile(r"dr4_binary|" + "|".join(map(re.escape, b.COLUMNS)))
# Only the step, the two descriptive table writers, the column-doc generator and the output member list
# (file names only) may name these columns or the step.
# integ21 F1: tools/release_columns.py is the release-package column-doc generator (TABLE12_DOCS).
ALLOWED = {"cat1/dr4_binary.py", "cat1/tables.py", "cat1/ai_review.py", "cat1/columns_doc.py",
           "tools/backup_manifest.py", "tools/release_columns.py"}


def test_descriptive_only_no_tier_test_or_scoring_module_reads_binary_columns():
    """Class guard: any cat1 or tools module outside the writers that names the columns or imports the step fails."""
    hits = sorted(
        str(path.relative_to(ROOT)) for folder in ("cat1", "tools") for path in (ROOT / folder).rglob("*.py")
        if str(path.relative_to(ROOT)) not in ALLOWED and NAMES.search(path.read_text(encoding="utf-8"))
    )
    assert hits == []
    tiers_text = (ROOT / "cat1/tiers.py").read_text(encoding="utf-8")
    assert "13_event_transits" not in tiers_text and "12_ai_review" not in tiers_text


def test_real_bucket_excerpt_reproduces_full_run_rows():
    """R1: re-read 40 staged run-list sources from the verified bucket copy and match the full-run rows."""
    expected_path = REALDATA / "dr4_binary_excerpt.parquet"
    # Own opt-in variable: tests/conftest.py clears REBUILD_BUCKET_SOURCE so offline tests never read the bucket.
    prefix = os.environ.get("EBCOL1_BUCKET_PREFIX", "").strip()
    if not expected_path.is_file() or not prefix:
        pytest.skip("ebcol1 real excerpt or EBCOL1_BUCKET_PREFIX not available on this host")
    expected = pq.read_table(expected_path)
    ids = expected["source_id"].to_pylist()
    arch = fetch_bucket.Archive(fetch_bucket.GCS(), prefix, workers=4)
    got, summary = b.build(arch, ids, threads=8)
    assert got.equals(expected)
    assert summary["counts_roster"]["denominator"] == len(ids)
