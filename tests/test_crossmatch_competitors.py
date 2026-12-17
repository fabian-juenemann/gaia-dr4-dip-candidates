"""Offline cross-match checks using only synthetic lists and event times."""

from dataclasses import replace
from hashlib import md5, sha256
from pathlib import Path, PureWindowsPath
import re
import struct
import warnings
from zipfile import LargeZipFile, ZIP_LZMA, ZipFile, ZipInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from markdown_sections import extract_section, parse_atx_headings, split_markdown_lines
from tools import crossmatch_competitors as cross


SID = 2**59 + 1
OTHER = SID + 1
FIELD = SID + 2


def write_run(path, ids=(SID, OTHER, SID, FIELD), dtype=pa.int64(), **columns):
    pq.write_table(pa.table({
        "source_id": pa.array(ids, type=dtype),
        "in_fixed": [True, False, True, False],
        "in_v21": [True, False, True, True],
        "in_v1_delta": [False, True, False, False],
        "ra": [0.0, 100.0, 0.000001, None],
        "dec": [0.0, 0.0, 0.0, None],
        "esa_ra": [10.0, None, 10.0, None],
        "esa_dec": [0.0, None, 0.0, None],
        **columns,
    }), path)
    return path


@pytest.fixture
def matcher(tmp_path):
    return cross.Matcher(cross.read_runlist(write_run(tmp_path / "runlist.parquet")))


def test_exact_id_and_dedup_without_float_rounding(matcher):
    assert float(SID) == float(OTHER)
    objects = cross.csv_objects(f"source_id\n{SID}\n{OTHER}\n{FIELD + 1}\n", "ids.csv",
                                pos_cols=None)
    assert all(isinstance(obj.sid, np.int64) for obj in objects)
    result = matcher.match(objects)
    assert result.by_id == (SID, OTHER)
    assert result.by_pos == ()
    assert matcher.run.raw_rows == 4
    assert matcher.run.counts == (3, 1, 2, 1)
    assert matcher.run.esa_count == 1
    assert len(matcher.run.positions) == 2
    assert cross.matched_counts(result.by_id, matcher.run) == "2 (2; 1/1/1)"


def test_reject_float_parquet_ids(tmp_path):
    path = write_run(tmp_path / "runlist.parquet", ids=(1.0, 2.0, 1.0, 3.0), dtype=pa.float64())
    with pytest.raises(cross.InputError, match="signed int64"):
        cross.read_runlist(path)


def test_position_only_and_id_position_disagreement(matcher):
    pos = cross.csv_objects("ra,dec\n10,0\n", "positions.csv", id_col=None)
    both = cross.csv_objects(f"source_id,ra,dec\n{OTHER},10,0\n{SID},0,0\n", "both.csv")
    result = matcher.match(pos + both)
    assert result.by_id == (OTHER, SID)
    assert result.by_pos == (SID, SID)
    assert result.position_only == [(pos[0], SID)]
    assert result.disagreements == [(both[0], SID)]
    assert not result.ambiguous


def test_position_only_duplicates_fold_into_one_id_keyed_object(matcher):
    rows = cross.csv_objects(
        f"source_id,ra,dec\n,9.9999,0\n{SID},10,0\n{SID},10.0002,0\n,10.0004,0\n"
        ",20,0\n,20,0\n", "mixed.csv")
    sample = cross.Sample("Mixed", (), "source_id, ra, dec", lambda _: rows, 6, expected_objects=2)
    listed, objects, matches = cross.analyze(None, sample, matcher)
    assert listed == 6
    assert objects == [rows[1], rows[4]]
    assert matches.id_tested == 1
    assert matches.pos_tested == 2
    assert matches.by_pos == (SID,)
    with pytest.raises(cross.InputError, match="unexpected listed row count"):
        cross.analyze(None, replace(sample, expected=5), matcher)
    with pytest.raises(cross.InputError, match="unexpected distinct-object count"):
        cross.analyze(None, replace(sample, expected_objects=3), matcher)


def test_position_only_row_near_two_ids_invalidates_list(matcher):
    # The first and last RAs straddle zero, and one object has more than one row.
    rows = cross.csv_objects(
        f"source_id,ra,dec\n{SID},359.9999,0\n{SID},359.99995,0\n{OTHER},0.0001,0\n,0,0\n",
        "mixed.csv")
    sample = cross.Sample("Ambiguous", (), "source_id, ra, dec", lambda _: rows, 4)
    with pytest.raises(cross.InputError, match=r"mixed.csv:5: coordinates overlap multiple ID-keyed objects"):
        cross.analyze(None, sample, matcher)


def test_inclusive_radius_and_ra_wrap():
    run = cross.RunList("runlist.parquet", 1, {SID: (True, False, False)}, {SID: (0.0, 0.0)}, 0)
    matcher = cross.Matcher(run)
    assert matcher.nearby((cross.RADIUS_DEG, 0)) == (SID,)
    assert matcher.nearby((0, -cross.RADIUS_DEG)) == (SID,)
    assert matcher.nearby((360 - 0.999 * cross.RADIUS_DEG, 0)) == (SID,)
    assert matcher.nearby((1.001 * cross.RADIUS_DEG, 0)) == ()
    assert matcher.nearby((0, -1.001 * cross.RADIUS_DEG)) == ()


def test_multiple_nearby_sources_withhold_position_match():
    run = cross.RunList("runlist.parquet", 2,
                        {SID: (True, True, False), OTHER: (False, False, True)},
                        {SID: (0, 0), OTHER: (0, 0.5 * cross.RADIUS_DEG)}, 1)
    obj = cross.Object(np.int64(SID), (0, 0), "ambiguous.csv:2")
    result = cross.Matcher(run).match([obj])
    assert result.by_id == (SID,)
    assert result.by_pos == ()
    assert result.ambiguous == [(obj, (SID, OTHER))]


@pytest.mark.parametrize("bad_row", [
    "123.0,10,0", "1e18,10,0", "9223372036854775808,10,0", "123,10,",
    "123,10,inf", "123,10,0,extra", '"123,10,0',
    "123,1_0,0", "123,10,０", "123, 10,0", '123,10,"0 "', '123,10,"\t"',
])
def test_bad_row_cannot_yield_partial_counts(matcher, bad_row, capsys):
    def load(_):
        return cross.csv_objects(f"source_id,ra,dec\n{SID},10,0\n{bad_row}\n", "bad.csv")

    sample = cross.Sample("Broken input", (), "source_id, ra, dec", load, 2)
    output, failures = cross.table(None, (sample,), matcher)
    assert output == []
    assert failures[0][0] == sample
    assert "bad.csv:3" in failures[0][1]
    report = capsys.readouterr().out
    assert "Broken input | n/a (list failed verification) | n/a (list failed verification)" in report
    assert str(SID) not in report


def add_receipt(path, *, key=None, receipt_name="receipt.txt", zenodo=False):
    payload = path.read_bytes()
    checksum = md5(payload, usedforsecurity=False).hexdigest() if zenodo else sha256(payload).hexdigest()
    fields = f"zenodo=md5:{checksum} md5={checksum}" if zenodo else f"sha256={checksum}"
    receipt = path.with_name(receipt_name)
    receipt.write_text(f"{key or path.name} size={len(payload)} {fields}\n")
    return receipt


def test_bad_file_checksum_stops_parser(tmp_path):
    path = tmp_path / "list.csv"
    path.write_text(f"source_id,ra,dec\n{SID},10,0\n")
    add_receipt(path)
    path.write_text(f"source_id,ra,dec\n{OTHER},10,0\n")
    with pytest.raises(cross.InputError, match=r"list.csv: file checksum differs"):
        cross.csv_file(tmp_path, cross.File(path.name))


def test_zip_only_reads_selected_regular_member(tmp_path):
    path = tmp_path / "sample.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("catalog/list.csv", f"source_id,ra,dec\n{SID},10,0\n")
        archive.writestr("../outside", "not a selected member")
    add_receipt(path)
    data = cross.csv_file(tmp_path, cross.File(path.name, "catalog/list.csv"))
    assert [obj.sid for obj in data] == [SID]
    assert set(p.name for p in tmp_path.iterdir()) == {path.name, "receipt.txt"}


@pytest.mark.parametrize("fault", ["corrupt-lzma", "large-zip"])
def test_archive_reader_errors_withhold_only_the_failed_list(tmp_path, matcher, monkeypatch, capsys, fault):
    path = tmp_path / "sample.zip"
    text = f"source_id,ra,dec\n{SID},10,0\n"
    with ZipFile(path, "w", compression=ZIP_LZMA) as archive:
        archive.writestr("list.csv", text)
        offset = archive.getinfo("list.csv").header_offset
    if fault == "corrupt-lzma":
        payload = bytearray(path.read_bytes())
        name_size, extra_size = struct.unpack_from("<HH", payload, offset + 26)
        header = offset + 30 + name_size + extra_size
        props_size, = struct.unpack_from("<H", payload, header + 2)
        payload[header + 4 + props_size] = 0xff  # Invalid initial LZMA range-coder byte.
        path.write_bytes(payload)
    else:
        def needs_zip64(*args, **kwargs):
            raise LargeZipFile("synthetic ZIP64 reader error")

        monkeypatch.setattr(cross.zipfile, "ZipFile", needs_zip64)
    add_receipt(path)
    spec = cross.File(path.name, "list.csv")
    broken = cross.Sample("Failed archive", (spec,), "source_id, ra, dec",
                          lambda root: cross.csv_file(root, spec), 1)
    intact = cross.Sample("Independent input", (), "source_id, ra, dec",
                          lambda root: cross.csv_objects(text, "verified.csv"), 1)
    output, failures = cross.table(tmp_path, (broken, intact), matcher)
    assert [sample for sample, _ in output] == [intact]
    assert len(failures) == 1 and failures[0][0] == broken
    assert failures[0][1].startswith("sample.zip!list.csv: ")
    assert "| Failed archive | n/a (list failed verification) |" in capsys.readouterr().out


@pytest.mark.parametrize(("case", "error"), [
    ("missing member", "archive member missing or duplicated"),
    ("duplicate member", "archive member missing or duplicated"),
    ("backslash member", "unsafe or oversized archive member"),
    ("directory member", "unsafe or oversized archive member"),
    ("oversized member", "unsafe or oversized archive member"),
    ("encrypted member", "encrypted archive member"),
    ("invalid UTF-8 member", "utf-8"),
    ("invalid ZIP", "not a zip file"),
    ("missing receipt", "No such file"),
    ("oversized receipt", "receipt exceeds reader limit"),
    ("oversized archive", "archive exceeds reader limit"),
    ("duplicate receipt", "missing or ambiguous receipt entry"),
    ("malformed receipt", "malformed receipt fields"),
    ("duplicate receipt field", "malformed receipt fields"),
    ("missing checksum", "invalid receipt checksum"),
    ("bad SHA format", "invalid receipt checksum"),
    ("bad SHA digest", "file checksum differs from receipt"),
    ("missing size", "file size differs from receipt"),
    ("bad size", "file size differs from receipt"),
    ("bad MD5 algorithm", "Zenodo checksum was not verified"),
    ("bad MD5 verification", "Zenodo checksum was not verified"),
    ("bad MD5 format", "invalid receipt checksum"),
    ("bad MD5 digest", "file checksum differs from receipt"),
    ("missing retry receipt", "receipt_123.txt"),
    ("missing mapped entry", "missing or ambiguous receipt entry"),
])
def test_archive_and_receipt_rejection(case, error, tmp_path, monkeypatch):
    retry = case in ("missing retry receipt", "missing mapped entry")
    relative = "z123/retry/local.zip" if retry else "sample.zip"
    path = tmp_path / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    member = {
        "backslash member": "catalog\\list.csv",
        "directory member": "catalog/",
    }.get(case, "list.csv")
    info = ZipInfo(member)
    info.create_system = 3
    info.external_attr = 0o100644 << 16
    with ZipFile(path, "w") as archive:
        archive.writestr(info, b"\xff" if case == "invalid UTF-8 member" else b"input")
        if case == "duplicate member":
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", message="Duplicate name:", category=UserWarning)
                archive.writestr(info.filename, b"another input")
    raw = bytearray(path.read_bytes())
    if case == "oversized member":
        # Advertise a large uncompressed size without allocating or inflating it.
        struct.pack_into("<I", raw, raw.index(b"PK\x01\x02") + 24, cross.MAX_TEXT_BYTES + 1)
    elif case == "encrypted member":
        for signature, offset in ((b"PK\x03\x04", 6), (b"PK\x01\x02", 8)):
            raw[raw.index(signature) + offset] |= 1
    elif case == "missing member":
        member = "other.csv"
    elif case == "invalid ZIP":
        raw = b"not a zip archive"
    elif case == "oversized archive":
        monkeypatch.setattr(cross, "MAX_TEXT_BYTES", len(raw) - 1)
    path.write_bytes(raw)
    zenodo = retry or "MD5" in case
    if case != "missing receipt":
        receipt_filename = "receipt_123.txt" if case == "missing mapped entry" else "receipt.txt"
        # Wrong receipt paths and entry names are intentionally populated as decoys.
        key = "owner/remote.zip" if case == "missing retry receipt" else path.name
        receipt = add_receipt(path, key=key, receipt_name=receipt_filename, zenodo=zenodo)
        line = receipt.read_text()
        checksum = (md5(raw, usedforsecurity=False) if zenodo else sha256(raw)).hexdigest()
        changes = {
            "duplicate receipt": line * 2,
            "malformed receipt": line.rstrip() + " badfield\n",
            "duplicate receipt field": line.rstrip() + " size=1\n",
            "missing checksum": line.replace("sha256=", "other="),
            "bad SHA format": line.replace(checksum, "g" * 64),
            "bad SHA digest": line.replace(checksum, "0" * 64),
            "missing size": line.replace("size=", "other="),
            "bad size": line.replace(f"size={len(raw)}", "size=1"),
            "bad MD5 algorithm": line.replace("zenodo=md5:", "zenodo=sha256:"),
            "bad MD5 verification": line.replace(f" md5={checksum}", " md5="),
            "bad MD5 format": line.replace(checksum, "abc"),
            "bad MD5 digest": line.replace(checksum, "0" * 32),
        }
        receipt.write_text(changes.get(case, line))
        if case == "oversized receipt":
            monkeypatch.setattr(cross, "MAX_RECEIPT_BYTES", receipt.stat().st_size - 1)

    def files():
        return {p.relative_to(tmp_path): p.read_bytes() if p.is_file() else None
                for p in tmp_path.rglob("*")}

    if case != "invalid UTF-8 member":
        monkeypatch.setattr(ZipFile, "open", lambda *args: pytest.fail("invalid member was opened"))
    before = files()
    spec = cross.File(relative, member, "remote.zip" if retry else None)
    with pytest.raises(cross.InputError, match=error):
        spec.read(tmp_path)
    assert files() == before


@pytest.mark.parametrize("use_zip", [False, True])
def test_only_the_verified_bytes_are_parsed(tmp_path, monkeypatch, use_zip):
    path = tmp_path / ("test.zip" if use_zip else "test.csv")
    if use_zip:
        with ZipFile(path, "w") as archive:
            archive.writestr("list.csv", "verified")
    else:
        path.write_text("verified")
    add_receipt(path)
    spec = cross.File(path.name, "list.csv" if use_zip else None)
    verify = spec._verify

    def verify_then_replace(payload, fields):
        verify(payload, fields)
        path.write_text("changed")

    monkeypatch.setattr(cross.File, "_verify", staticmethod(verify_then_replace))
    assert spec.read(tmp_path) == "verified"


def test_retry_lookup_and_mapped_zenodo_md5_receipt(tmp_path):
    path = tmp_path / "z123/retry/local.zip"
    path.parent.mkdir(parents=True)
    with ZipFile(path, "w") as archive:
        archive.writestr("list.csv", "verified")
    retry = add_receipt(path, key="owner/remote.zip", receipt_name="receipt_123.txt", zenodo=True)
    spec = cross.File("z123/retry/local.zip", "list.csv", "remote.zip")
    assert spec.read(tmp_path) == "verified"
    original = path.parent.parent / "receipt.txt"
    assert spec.original_mismatch(tmp_path) is None
    line = retry.read_text()
    original.write_text(line + "MD5_MISMATCH owner/remote.zip\n")
    assert spec.original_mismatch(tmp_path) is None  # The observed checksum agrees.
    original.write_text(re.sub(r" md5=[0-9a-f]{32}", " md5=", line) + "MD5_MISMATCH different/remote.zip\n")
    assert spec.original_mismatch(tmp_path) is None  # The marker is for a different file.
    original.write_text(re.sub(r" md5=[0-9a-f]{32}", " md5=", line) + "MD5_MISMATCH owner/remote.zip\n")
    assert spec.original_mismatch(tmp_path) == Path("z123/receipt.txt")


MASK_README_TEXT = (
    "The recommended mask rejects G-band epoch photometry at OBMT 2227.8–2242.7 "
    "in all FoVs and CCD rows, at least for G ≥ 13.5.\n"
    "All files are aggregate statistics. They contain no source identifiers and no sky coordinates.\n"
    "Definitions: W = OBMT 2227.8–2242.5 (mask window); W_core = OBMT 2230.6–2238.0.\n"
    "| `bin` | `g_obs_time` (BJD_TCB − 2455198.5, d). |\n"
    "bad = (rev >= 2227.8) & (rev <= 2242.7)\n"
    "With only `g_obs_time`, reject 1953.78–1957.53 (padded for the barycentric correction).\n"
)


def write_mask(root, text=MASK_README_TEXT):
    path = root / cross.MASK_README.path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    add_receipt(path, key="README.md")


def write_acri(root):
    (root / cross.ACRI_FILES).parent.mkdir(parents=True)
    (root / cross.ACRI_FILES).write_bytes(b"")
    (root / cross.ACRI_RECORD).write_text(
        '<!doctype html>\n<title>Redirecting...</title>\n'
        '<p><a href="/api/records/1234">/api/records/1234</a>.\n'
    )


def test_all_report_comparison_lines_distinguish_untested_from_zero(tmp_path, matcher, monkeypatch, capsys):
    root = tmp_path / "competitors"
    write_mask(root)
    write_acri(root)
    id_only = cross.csv_objects(f"source_id\n{FIELD + 1}\n", "ids.csv", pos_cols=None)
    pos_only = cross.csv_objects("ra,dec\n20,0\n", "coords.csv", id_col=None)
    both = cross.csv_objects(f"source_id,ra,dec\n{SID},10,0\n", "both.csv")
    for section in ("PRIMARY", "SUPPLEMENTARY"):
        monkeypatch.setattr(cross, section, tuple(
            cross.Sample(f"{section} {label}", (), "synthetic fields",
                         lambda _, rows=rows: rows, 1)
            for label, rows in (("ID only", id_only), ("position only", pos_only), ("both", both))
        ))

    for position_coverage in (True, False):
        run = matcher.run if position_coverage else replace(matcher.run, positions={})
        assert cross.render(root, cross.Matcher(run)) == 0
        report = capsys.readouterr().out
        assert not re.search(r"\b(?:None|unavailable)\b|\bn/a(?! \([^\n)]+\))", report)
        expected_rows, expected_provenance = {}, {}
        for section in ("PRIMARY", "SUPPLEMENTARY"):
            for label, ids, positions in (("ID only", True, False), ("position only", False, True),
                                          ("both", True, True)):
                stage = f"{section} {label}"
                id_na = "n/a (no IDs in list)"
                pos_na = "n/a (no run-list coordinates)" if positions else "n/a (no coordinates in list)"
                pos_tested = positions and position_coverage
                hit = label == "both"
                zero, one = "0 (0; 0/0/0)", "1 (1; 1/1/0)"
                result = one if hit else zero
                expected_rows[stage] = [
                    "1", "1", "1" if ids else id_na, result if ids else id_na,
                    "1" if pos_tested else pos_na, result if pos_tested else pos_na,
                    "0" if pos_tested else pos_na,
                ]
                hit_or_zero = f"`{SID}`" if hit else "0"
                expected_provenance[stage] = [
                    f"- ID matches: {hit_or_zero if ids else id_na}.",
                    f"- Position matches: {hit_or_zero if pos_tested else pos_na}.",
                ]
        expected_rows["Taubenheim (24817700), mask study"] = ["n/a (aggregate-only study)"] * 7
        expected_rows["Acri (23848517)"] = ["n/a (record redirect and empty file inventory)"] * 7

        rows, provenance = {}, {}
        stage = None
        headings_by_line = {h.line_index: h for h in parse_atx_headings(report)}
        for idx, line in enumerate(split_markdown_lines(report)):
            heading = headings_by_line.get(idx)
            if line.startswith("| ") and not line.startswith(("| Work / stage", "| ---")):
                row = [cell.strip() for cell in line.strip("|").split("|")]
                assert row[0] not in rows
                rows[row[0]] = row[1:]
            elif heading is not None and heading.level == 3:
                stage = heading.text
                assert stage not in provenance
                provenance[stage] = []
            elif line.startswith(("- ID matches:", "- Position matches:")):
                provenance[stage].append(line)
        assert rows == expected_rows
        assert provenance == expected_provenance
        assert "- Acri overlap: n/a (record redirect and empty file inventory)." in report
        assert "- Taubenheim overlap: n/a (no object list)." in report
        assert "Fixed sources inside the recommended mask: n/a (no recognized event-time columns" in report


def test_report_formats_receipt_and_snapshot_paths_as_posix(tmp_path, matcher, monkeypatch, capsys):
    root = tmp_path / "competitors"
    write_mask(root)
    write_acri(root)
    file = cross.File("z123/retry/list.csv")
    path = root / file.path
    path.parent.mkdir(parents=True)
    path.write_text(f"source_id,ra,dec\n{SID},10,0\n")
    receipt = add_receipt(path, receipt_name="receipt_123.txt", zenodo=True)
    (path.parent.parent / "receipt.txt").write_text(
        re.sub(r" md5=[0-9a-f]{32}", " md5=", receipt.read_text()) + "MD5_MISMATCH list.csv\n")
    receipt_path = cross.File.receipt_path.fget
    monkeypatch.setattr(cross.File, "receipt_path",
                        property(lambda file: PureWindowsPath(receipt_path(file).as_posix())))
    for name in ("ACRI_FILES", "ACRI_RECORD"):
        monkeypatch.setattr(cross, name, PureWindowsPath(getattr(cross, name).as_posix()))
    sample = cross.Sample("Retried input", (file,), "source_id, ra, dec",
                          lambda root: cross.csv_file(root, file), 1)
    monkeypatch.setattr(cross, "PRIMARY", (sample,))
    monkeypatch.setattr(cross, "SUPPLEMENTARY", ())
    assert cross.render(root, matcher) == 0
    report = capsys.readouterr().out
    for name in ("z123/retry/receipt_123.txt", "z123/receipt.txt",
                 "z23848517/files.txt", "z23848517/record.json"):
        assert f"`{name}`" in report
        assert str(PureWindowsPath(name)) not in report


def test_report_verifies_mask_lines_and_checks_unprojected_parquet_schema(tmp_path, monkeypatch, capsys):
    root = tmp_path / "competitors"
    write_mask(root, "\n\n" + MASK_README_TEXT)
    write_acri(root)
    path = write_run(tmp_path / "runlist.parquet", t_peak_gaia=[None] * 4,
                     metadata=[{"legacy_event_time": None}] * 4)
    run = cross.read_runlist(path)
    assert set(run.event_time_columns) == {"t_peak_gaia", "metadata.legacy_event_time"}
    monkeypatch.setattr(cross, "PRIMARY", ())
    monkeypatch.setattr(cross, "SUPPLEMENTARY", ())
    assert cross.render(root, cross.Matcher(run)) == 0
    output = capsys.readouterr().out
    mask = cross.MASK_README.label
    assert f"`{mask}:3,7`), at least for G >= 13.5" in output
    assert f"2227.8 to 2242.5 revolutions (`{mask}:5`)" in output
    assert "The README defines mask window W as 2227.8 to 2242.5" in output
    assert "statistics mask" not in output
    assert f"2455198.5 (`{mask}:8,6`)" in output
    assert f"coordinates (`{mask}:4`)" in output
    assert "n/a (event-time columns present but no complete fixed-source event roster verified)" in output
    assert "no recognized event-time columns" not in output


def test_unverified_acri_and_mask_claims_are_withheld(tmp_path, matcher, monkeypatch, capsys):
    root = tmp_path / "competitors"
    write_acri(root)
    (root / cross.ACRI_FILES).write_text("new.csv\n")
    write_mask(root, MASK_README_TEXT.replace("Definitions:", "Unknown:"))
    monkeypatch.setattr(cross, "PRIMARY", ())
    monkeypatch.setattr(cross, "SUPPLEMENTARY", ())
    assert cross.render(root, matcher) == 1
    output = capsys.readouterr().out
    assert "n/a (snapshot not verified)" in output
    assert "contains a redirect response" not in output
    assert "n/a (mask evidence failed verification)" in output
    missing = extract_section(output, "## Missing or unverified inputs")
    assert "- Taubenheim overlap: n/a (study evidence not verified). " in missing
    assert f"{cross.MASK_README.label}: cannot verify mask window W" in missing
    assert "2242.5" not in output
    (root / cross.ACRI_FILES).write_bytes(b"")
    (root / cross.ACRI_RECORD).write_text('{"files": []}')
    with pytest.raises(cross.InputError, match="record redirect were not verified"):
        cross.verify_acri_snapshot(root)


MASK = cross.Mask((2227.8, 2242.7), (1953.78, 1957.53))


def test_mask_inclusive_and_count_unique_fixed_sources():
    events = [{"source_id": sid, "obmt": time} for sid, time in (
        (SID, 2227.8), (SID, 2242.7), (OTHER, 2242.7), (FIELD, 2242.70001),
        (FIELD + 1, 2230.0),
    )]
    result = cross.count_fixed_events_in_mask([SID, OTHER, FIELD], events, time_field="obmt",
                                              time_scale="obmt_rev", mask=MASK)
    assert result == cross.MaskCount(2, 3, 3, (SID, OTHER))


def test_mask_proxy_is_explicit_and_partial_times_cannot_report_zero():
    events = [{"source_id": SID, "t_peak_gaia": 1957.53}]
    kwargs = dict(time_field="t_peak_gaia", time_scale="gaia_day_proxy", mask=MASK)
    assert cross.count_fixed_events_in_mask([SID], events, **kwargs).count == 1
    assert cross.count_fixed_events_in_mask([SID, OTHER], events, **kwargs) == cross.MaskCount(
        None, 2, 1, None
    )
    events.append({"source_id": SID, "t_peak_gaia": np.nan})
    assert cross.count_fixed_events_in_mask([SID], events, **kwargs).count is None


@pytest.mark.parametrize("invalid", ["2230_0", "２２３０", " 2230.0 ", "2230\n", b"2230", True, np.bool_(True)])
def test_malformed_event_time_withholds_count_even_with_a_valid_time(invalid):
    kwargs = dict(time_field="obmt", time_scale="obmt_rev", mask=MASK)
    events = [{"source_id": SID, "obmt": "2230.0"}]
    assert cross.count_fixed_events_in_mask([SID], events, **kwargs) == cross.MaskCount(1, 1, 1, (SID,))
    events.append({"source_id": SID, "obmt": invalid})
    assert cross.count_fixed_events_in_mask([SID], events, **kwargs) == cross.MaskCount(None, 1, 0, None)
