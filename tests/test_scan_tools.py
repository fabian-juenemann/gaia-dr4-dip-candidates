"""Exercise the local scanners with synthetic files only."""

import json
from pathlib import Path
import stat
from types import SimpleNamespace

import pytest

from tools import backup_manifest as manifest
from tools import list_old_dois, scan_secrets

FAKE_VALUE = b"FAKE" + b"_NOT" + b"_REAL" + b"123"
FAKE_ASSIGNMENT = b"ZENODO_TOKEN=" + FAKE_VALUE
FAKE_DOI = b"10.5281/zenodo.12345678"


@pytest.mark.parametrize("data", [
    pytest.param(b"zenodo_token = '" + FAKE_VALUE + b"'", id="python"),
    pytest.param(b'{"client_secret": "' + FAKE_VALUE + b'"}', id="json"),
    pytest.param(FAKE_ASSIGNMENT, id="env"),
])
def test_assigned_secret_forms(data):
    assert [rule for rule, _, _ in scan_secrets.scan_bytes(data)] == ["assigned_secret"]


def test_assigned_secret_ignores_short_value():
    assert not list(scan_secrets.scan_bytes(b'password = "' + FAKE_VALUE[:-1] + b'"'))


@pytest.fixture(params=["secrets", "dois"])
def cli(tmp_path, request):
    root = tmp_path / "workspace"
    root.mkdir()
    if request.param == "secrets":
        out = tmp_path / "scan.json"
        tool, output_flag = scan_secrets, "--json"
    else:
        out = tmp_path / "dois.tsv"
        tool, output_flag = list_old_dois, "--out"

    def run(*options):
        return tool.main([str(root), output_flag, str(out), *options])

    return root, out, run


def guard_access(monkeypatch, file_paths, directories):
    open_path, read_bytes, scandir = manifest.os.open, Path.read_bytes, manifest.os.scandir

    def check_file(path):
        assert path not in file_paths, f"opened a protected synthetic file: {path.name}"
        assert not any(d in path.parents for d in directories), "opened a file in a pruned directory"

    def guarded_open(path, *args, **kwargs):
        check_file(Path(path))
        return open_path(path, *args, **kwargs)

    def guarded_read(path):
        check_file(path)
        return read_bytes(path)

    def guarded_scandir(path):
        path = Path(path)
        assert not any(d == path or d in path.parents for d in directories), "entered a pruned directory"
        return scandir(path)

    monkeypatch.setattr(manifest.os, "open", guarded_open)
    monkeypatch.setattr(Path, "read_bytes", guarded_read)
    monkeypatch.setattr(manifest.os, "scandir", guarded_scandir)


def test_walkers_prune_credentials_and_default_private_history(cli, monkeypatch):
    root, out, run = cli
    directories = [root / p for p in (".gcloud", "nested/.gcloud", "nested/.gcloud-stage2b",
                                     "03_conversation_history")]
    files = [root / p for p in (".gcs-worker-key.json", "nested/.gcs-worker-key.json", ".env", "nested/.env.fake")]
    for path in [*files, *(d / "synthetic.txt" for d in directories)]:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(FAKE_ASSIGNMENT + b"\n" + FAKE_DOI)
    (root / "safe.txt").write_bytes(FAKE_DOI)

    with monkeypatch.context() as patch:
        guard_access(patch, files, directories)
        assert run() == 0
    result = out.read_text(encoding="utf-8")
    if out.suffix == ".json":
        assert json.loads(result)["files_scanned"] == 1
    else:
        assert result.splitlines()[1:] == ["safe.txt\t12345678\t1\t1"]


def test_secret_scan_can_opt_in_to_synthetic_private_history(tmp_path):
    root = tmp_path / "workspace"
    history = root / "03_conversation_history"
    history.mkdir(parents=True)
    (history / "synthetic.txt").write_bytes(FAKE_ASSIGNMENT)
    out = tmp_path / "scan.json"
    assert scan_secrets.main([str(root), "--include-03", "--json", str(out)]) == 1
    result = json.loads(out.read_text(encoding="utf-8"))
    assert [(item["rule"], item["path"]) for item in result["findings"]] == [
        ("assigned_secret", "03_conversation_history/synthetic.txt"),
    ]


@pytest.mark.parametrize("directory,pattern", [
    (".hidden", ".hidden"), (".hidden", ".hidden/"),
    (".parent/cache", "*/cache"), (".parent/cache", "*/cache/"),
])
def test_walkers_prune_globs_with_optional_trailing_slash(cli, monkeypatch, directory, pattern):
    root, out, run = cli
    excluded = root / directory
    excluded.mkdir(parents=True)
    (excluded / "synthetic.txt").write_bytes(FAKE_ASSIGNMENT + b"\n" + FAKE_DOI)
    ignored_file = root / "ignored.txt"
    ignored_file.write_bytes(FAKE_ASSIGNMENT + b"\n" + FAKE_DOI)
    with monkeypatch.context() as patch:
        guard_access(patch, [ignored_file], [excluded])
        assert run("--exclude", pattern, "--exclude", "ignored.txt") == 0
    result = out.read_text(encoding="utf-8")
    if out.suffix == ".json":
        assert json.loads(result)["files_scanned"] == 0
    else:
        assert len(result.splitlines()) == 1


def test_walkers_skip_symlinks(cli, tmp_path, monkeypatch, capsys):
    root, out, run = cli
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "synthetic.txt"
    target.write_bytes(FAKE_ASSIGNMENT + b"\n" + FAKE_DOI)
    linked_file, linked_dir = root / "linked.txt", root / "linked-dir"
    try:
        linked_file.symlink_to(target)
        linked_dir.symlink_to(outside, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")
    with monkeypatch.context() as patch:
        guard_access(patch, [linked_file, target], [linked_dir, outside])
        assert run() == 0
    printed = capsys.readouterr()
    if out.suffix == ".json":
        report = json.loads(out.read_text(encoding="utf-8"))
        assert {item["path"] for item in report["skipped_paths"]} == {"linked.txt", "linked-dir"}
    else:
        assert "skipped linked.txt" in printed.err
        assert "skipped linked-dir" in printed.err


def test_walkers_skip_junctions_and_special_files(cli, monkeypatch, capsys):
    root, out, run = cli
    entries = [
        ("junction", stat.S_IFDIR, stat.FILE_ATTRIBUTE_REPARSE_POINT),
        ("pipe", stat.S_IFIFO, 0),
    ]
    children = []
    for name, mode, attributes in entries:
        info = SimpleNamespace(st_mode=mode, st_file_attributes=attributes, st_nlink=1)
        children.append(SimpleNamespace(
            name=name, path=str(root / name), stat=lambda *, follow_symlinks, info=info: info,
            is_dir=lambda mode=mode: stat.S_ISDIR(mode), is_symlink=lambda: False,
        ))

    class Directory:
        entries = iter(children)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def __iter__(self):
            return self

        def __next__(self):
            return next(self.entries)

    def scandir(path):
        assert path == root, "entered a synthetic junction"
        return Directory()

    with monkeypatch.context() as patch:
        guard_access(patch, [root / "pipe"], [])
        patch.setattr(manifest.os, "scandir", scandir)
        assert run() == 0
    printed = capsys.readouterr()
    if out.suffix == ".json":
        report = json.loads(out.read_text(encoding="utf-8"))
        assert {item["path"] for item in report["skipped_paths"]} == {"junction", "pipe"}
    else:
        assert "skipped junction" in printed.err
        assert "skipped pipe" in printed.err


def deny_reads(monkeypatch, locked):
    open_path, read_bytes = manifest.os.open, Path.read_bytes

    def guarded_open(path, *args, **kwargs):
        if Path(path) == locked:
            raise PermissionError("synthetic read failure")
        return open_path(path, *args, **kwargs)

    def guarded_read(path):
        if path == locked:
            raise PermissionError("synthetic read failure")
        return read_bytes(path)

    monkeypatch.setattr(manifest.os, "open", guarded_open)
    monkeypatch.setattr(Path, "read_bytes", guarded_read)


def test_scan_returns_failure_for_unreadable_file(tmp_path, monkeypatch):
    locked = tmp_path / "locked.txt"
    locked.write_bytes(b"synthetic data")
    out = tmp_path / "scan.json"
    deny_reads(monkeypatch, locked)
    assert scan_secrets.main([str(tmp_path), "--json", str(out)]) == 1
    assert json.loads(out.read_text(encoding="utf-8"))["unreadable"] == ["locked.txt"]


@pytest.mark.parametrize("text,expected", [
    (b"https://zenodo.org/api/deposit/depositions/12345678", [b"12345678"]),
    (b"https://doi.org/10.5281/ZENODO.12345678", [b"12345678"]),
    (b"zenodo.1234567890", []),
    (b"https://zenodo.org/uploads/12345678", [b"12345678"]),
], ids=["deposit-api", "uppercase", "too-long", "uploads"])
def test_old_doi_matches_valid_record_ids_only(text, expected):
    assert list_old_dois.RX.findall(text) == expected


def test_doi_inventory_reports_unreadable_file_and_writes_output(tmp_path, monkeypatch, capsys):
    locked = tmp_path / "locked.txt"
    locked.write_bytes(b"synthetic data")
    (tmp_path / "ok.txt").write_bytes(FAKE_DOI)
    out = tmp_path / "dois.tsv"
    deny_reads(monkeypatch, locked)
    assert list_old_dois.main([str(tmp_path), "--out", str(out)]) == 1
    assert "unreadable locked.txt: synthetic read failure" in capsys.readouterr().err
    assert out.read_text(encoding="utf-8").splitlines()[1:] == ["ok.txt\t12345678\t1\t1"]
