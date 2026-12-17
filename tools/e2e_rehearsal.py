"""One-command PROBE rehearsal of cloud/rebuild.sh from an empty start on small synthetic fixtures (rule 24 (7), E2EFIX).

    python -B -m tools.e2e_rehearsal --root DIR [LAST_STEP]

DIR must be absent or empty. The tool writes the fixture bucket tree to DIR/bucket and runs
`bash cloud/rebuild.sh --run-class PROBE LAST_STEP` (default kit) with REBUILD_FIXTURE_ROOT=DIR, so the run's data,
legacy and output trees are DIR/work/{D,legacy,out}. The rebuild stops before the first step that cannot run on
fixtures at this commit, prints REHEARSAL_NOT_YET_RUNNABLE and exits 3; this tool returns the rebuild exit code.
All fixture values are synthetic and never reach a release table.
"""

if __name__ == "__main__":
    from tools.e2e_rehearsal import main

    raise SystemExit(main())

import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile

REPO = Path(__file__).resolve().parents[1]
LEGACY_NAME = "legacy_inputs_20261205.tar.gz"
STAGING = "phase2_mega_release_prep/final_v4_upload_staging"
LEDGER = "phase2_mega_release_prep/outputs/mega_catalog_all_audited_verdicts.csv"
# Synthetic IDs above 2**53 so any float round trip would show.
SOURCE = 9_007_199_254_740_993
TRANSIT = 9_007_199_254_740_997
SOLUTION = 9_007_199_254_740_999
PACKET_FILES = ("observations.json", "raw_af.json", "dossier.json", "proof_panel.png", "reproduce.pyz")


def _dump(value):
    return json.dumps(value, allow_nan=False).encode("utf-8")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _csv_bytes(header, rows):
    stream = io.StringIO()
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def _tar_add(archive, name, raw):
    member = tarfile.TarInfo(name)
    member.size = len(raw)
    archive.addfile(member, io.BytesIO(raw))


def _legacy_tarball(path):
    """Withdrawn-table excerpt: one Table 01 row and the ledger."""
    with tarfile.open(path, "w:gz") as archive:
        _tar_add(archive, f"{STAGING}/01_catalog_gold_v4.csv", _csv_bytes(["gaia_dr4_source_id"], [[SOURCE]]))
        _tar_add(archive, LEDGER, _csv_bytes(["source_id", "event_id"], [[SOURCE, f"SYNTHETIC:{SOURCE}:1"]]))


def _packet():
    identity = dict(release="Gaia DR4", source_id=str(SOURCE), event_id=f"SYNTHETIC:{SOURCE}:1")
    event = dict(start=10.0, peak=10.5, end=11.0, sign="dip", original_marked=1,
                 published_peak_fraction=0.1, time_system="BJD TCB minus 2455197.5")
    phot = dict(source_id=SOURCE, transit_id=TRANSIT, solution_id=SOLUTION, g_n_obs=8, phot_ccd_proc_flags=[0],
                xp_ccd_info_flags=None, transit_acq_flags=0, transit_proc_flags=0)
    for band in ("g", "bp", "rp"):
        phot.update({f"{band}_obs_time": 10.5, f"{band}_mag": 16.8, f"{band}_flux": 90.0,
                     f"{band}_flux_error": 1.0, f"{band}_flux_over_error": 90.0})
    obs = dict(identity, coordinates_deg=[20.0, -3.0], event=event, asteroid={"state": "SYNTHETIC"},
               provenance={"synthetic": True}, phot={"status": "RETURNED", "rows": [phot]})
    for product in ("ast", "image", "field", "xpc", "nss", "all_source_astrometry"):
        obs[product] = {"status": "UNAVAILABLE", "unavailable": "SYNTHETIC fixture", "rows": []}
    af_row = dict(source_id=SOURCE, transit_id=TRANSIT, af_obs_time=[10.5], af_flux=[50.0], af_flux_error=[0.5],
                  phot_ccd_proc_flags=[0], ccd_acq_flags=[0], ccd_proc_flags=[0], transit_acq_flags=0)
    dossier = dict(identity, asteroid_state="SYNTHETIC", ready_for_referee=True,
                   photometry={"fit_event_transits": [TRANSIT], "event_transits": [TRANSIT]})
    files = {"observations.json": _dump(obs), "raw_af.json": _dump(dict(identity, status="RETURNED", rows=[af_row])),
             "dossier.json": _dump(dossier), "proof_panel.png": b"SYNTHETIC PNG", "reproduce.pyz": b"SYNTHETIC"}
    files["review.txt"] = (f"SYNTHETIC review of {SOURCE}, event {identity['event_id']}.\nSHA-256  Relative file\n"
                           + "".join(f"{_sha(files[name])}  {name}\n" for name in PACKET_FILES)).encode("utf-8")
    return identity, files


def _packet_run(folder):
    """One Stage 2B run folder in the bucket layout cat1.extract_packets reads."""
    folder.mkdir(parents=True)
    identity, files = _packet()
    directory = f"targets/{1:064x}"
    archive_path = folder / "stage2b_packets.tar.gz"
    with tarfile.open(archive_path, "w:gz") as archive:
        for name, raw in files.items():
            _tar_add(archive, f"{directory}/{name}", raw)
    raw = archive_path.read_bytes()
    entry = dict(identity, directory=directory, files={n: _sha(b) for n, b in files.items()}, ready_for_referee=True)
    (folder / "stage2b_manifest.json").write_bytes(_dump(dict(
        schema_version=1, hash_algorithm="SHA-256", primary_key=["release", "source_id", "event_id"],
        requested=1, packets=[entry], archive={"name": archive_path.name, "bytes": len(raw), "sha256": _sha(raw)})))


def build_fixtures(root):
    """Write the fixture bucket tree under root/bucket and return it."""
    bucket = Path(root) / "bucket"
    inputs = bucket / "v1_release/inputs"
    inputs.mkdir(parents=True)
    _legacy_tarball(inputs / LEGACY_NAME)
    (inputs / "SHA256SUMS").write_text(f"{_sha((inputs / LEGACY_NAME).read_bytes())}  {LEGACY_NAME}\n", encoding="utf-8")
    _packet_run(bucket / "phase2_stage2b/synthetic_run")
    return bucket


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, required=True, help="absent or empty directory for fixtures and outputs")
    parser.add_argument("last", nargs="?", default="kit", help="requested last rebuild step (default kit)")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.root)
    root = args.root.resolve()
    if root.exists() and any(root.iterdir()):
        parser.error(f"--root must be absent or empty (empty start): {root}")
    root.mkdir(parents=True, exist_ok=True)
    build_fixtures(root)
    env = {k: v for k, v in os.environ.items() if k not in ("RUN_SCRATCH_ROOT", "WORK_OUT", "SEED_FROM")}
    # rebuild.sh calls `python` and `python3`; run both as this interpreter (the box has no bare `python`, the VM image does).
    shim = root / "bin"
    shim.mkdir()
    for name in ("python", "python3"):
        (shim / name).write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n', encoding="utf-8")
        (shim / name).chmod(0o755)
    env.update(REBUILD_FIXTURE_ROOT=str(root), PYTHONDONTWRITEBYTECODE="1", PATH=f"{shim}{os.pathsep}{env.get('PATH', '')}")
    return subprocess.run(["bash", "cloud/rebuild.sh", "--run-class", "PROBE", args.last], cwd=REPO, env=env).returncode
