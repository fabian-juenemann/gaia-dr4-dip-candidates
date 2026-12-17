from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tools import positions_extract as pe

REAL = Path("/work/realdata/ndr4fix1")
REAL_FILE = REAL / "GaiaSource_0010_001_001.parquet"
REAL_SIZES = REAL / "_data_file_sizes.txt"


def blob(rel, size, generation=1):
    return SimpleNamespace(name=pe.PREFIX + rel, size=size, generation=generation)


@pytest.mark.parametrize("change, message", [
    (lambda b: b[:1], "not staged"),
    (lambda b: [b[0], blob("data/r/b.parquet", 9)], "official size"),
    (lambda b: [*b, blob("data/r/c.parquet", 1)], "Unknown object"),
])
def test_staged_copy_must_equal_the_official_file_list(change, message):
    official = pe.official_files("./data/r/a.parquet\t5\n./data/r/b.parquet\t7\n")
    staged = [blob("data/r/a.parquet", 5), blob("data/r/a.parquet.json", 1), blob("data/r/b.parquet", 7)]
    assert sorted(pe.check_staged(official, staged)) == [pe.PREFIX + "data/r/a.parquet", pe.PREFIX + "data/r/b.parquet"]
    with pytest.raises(ValueError, match=message):
        pe.check_staged(official, change([staged[0], staged[2]]))


def test_scan_keeps_roster_rows_sorted_and_stops_on_a_source_in_two_files(tmp_path):
    def write(name, ids):
        n = len(ids)
        pq.write_table(pa.table({"source_id": pa.array(ids, type=pa.int64()), **{
            c: pa.array([1.0] * n) for c in pe.COLUMNS[1:]}, "phot_g_mean_mag": pa.array([12.0] * n)}),
            tmp_path / name)

    write("a.parquet", [9, 5, 2])
    write("b.parquet", [7, 3])
    ids = pa.array([5, 3, 2**62], type=pa.int64())
    table = pe.scan(lambda name: tmp_path / name, ["b.parquet", "a.parquet"], ids, workers=2)
    assert table["source_id"].to_pylist() == [3, 5]
    assert table["esa_file"].to_pylist() == ["b.parquet", "a.parquet"]
    assert table.column_names == [*pe.COLUMNS, "esa_file"]
    write("c.parquet", [5])
    with pytest.raises(ValueError, match="more than one"):
        pe.scan(lambda name: tmp_path / name, ["a.parquet", "c.parquet"], ids, workers=2)


@pytest.mark.skipif(not REAL_FILE.is_file() or not REAL_SIZES.is_file(),
                    reason="real GaiaSource excerpt not staged under /work/realdata/ndr4fix1")
def test_real_gaiasource_file_and_official_list():
    official = pe.official_files(REAL_SIZES.read_text(encoding="ascii"))
    name = pe.PREFIX + "data/region=0010/sector_001/" + REAL_FILE.name
    assert len(official) == 2813 and official[name] == REAL_FILE.stat().st_size
    first = pq.ParquetFile(REAL_FILE).read_row_group(0, columns=["source_id"])["source_id"].to_pylist()[:3]
    ids = pa.array([*first, 1], type=pa.int64())
    table = pe.scan(lambda _: REAL_FILE, [name], ids, workers=1)
    assert table["source_id"].to_pylist() == sorted(first)
    assert table.schema.field("source_id").type == pa.int64()
    assert all(v is not None for c in ("ra", "dec", "ref_epoch") for v in table[c].to_pylist())
