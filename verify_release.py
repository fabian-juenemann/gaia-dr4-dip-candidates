"""Independent, one-command verifier for the Gaia DR4 dip candidate catalogue (release v1.0.0).

Standard library only for dataset verification (--zenodo-dir). Never prints raw Gaia source IDs.

Usage:
  1. Offline synthetic smoke test (0 download, runs in ~75 s; needs requirements-cloud.txt):
       python verify_release.py --offline

  2. Verify a downloaded Zenodo v1.0.0 folder (19 checks total, 20 with --with-relscan):
       python verify_release.py --zenodo-dir /path/to/GaiaDR4Zenodo
       python verify_release.py --zenodo-dir /path/to/GaiaDR4Zenodo --skip-weights
       python verify_release.py --zenodo-dir /path/to/GaiaDR4Zenodo --with-relscan

  3. Verify the downloaded Detector v2.1 frozen bundle integrity (needs requirements-detector.txt):
       python verify_release.py --verify-weights /path/to/v2_dr4_frozen_bundle_calibrated.pkl

Exit code 0 if every executed check passes; exit code 1 otherwise.
"""
from __future__ import annotations

import argparse
import collections
import csv
import hashlib
import io
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import zipfile

csv.field_size_limit(1 << 26)

ROOT = pathlib.Path(__file__).resolve().parent
EXPECTED_PKL_NAME = "v2_dr4_frozen_bundle_calibrated.pkl"
EXPECTED_PKL_SHA256 = "343eca82e8bd58ab08d1c0dd9837d43d558429227bb41a3cf0e24bd33a446ff2"
EXPECTED_PKL_BYTES = 603055585
EXPECTED_CUT_CONFIG_HASH = "9ea70b2091421683afded669"

EXPECTED_CLASSES = {
    "TIER_A_COMPLETE": 610,
    "TIER_A_PARTIAL": 104,
    "TIER_B": 13628,
    "SINGLE_EVENT_UNCONFIRMED": 27032,
    "NOT_A_DIP": 4300,
    "UNCLASSIFIED": 663,
}
EXPECTED_SIGNS = {
    "dip": 41374,
    "brightening": 4195,
    "non_variable_dynamical": 105,
    "": 663,
}
EXPECTED_FD = {
    "": 26851,
    "plain_DROP": 18,
    "plain_LIFT": 2836,
    "plain_ORDINARY": 11330,
    "plain_SET_ASIDE": 879,
    "stage2_DROP": 1558,
    "stage2_KEEP": 1042,
    "stage2_SET_ASIDE": 968,
    "stage3_KEEP": 393,
    "stage3_REMOVE": 462,
}
EXPECTED_NOVELTY = {
    "unmatched_all_checked": 839,
    "simbad_star_only": 42,
    "generic_gaia_tag_only": 400,
    "matched_known_or_published": 633,
}


class Scorecard:
    def __init__(self) -> None:
        self.rows: list[tuple[bool, str, str]] = []

    def check(self, ok: bool, name: str, detail: str) -> bool:
        self.rows.append((bool(ok), name, detail))
        tag = "PASS" if ok else "FAIL"
        print(f"  [{tag}] {name:<42s}  {detail}", flush=True)
        return bool(ok)

    @property
    def failed(self) -> int:
        return sum(1 for ok, _, _ in self.rows if not ok)

    def summary(self, elapsed_s: float) -> None:
        passed = len(self.rows) - self.failed
        print("-" * 92)
        status = "ALL CHECKS PASSED" if self.failed == 0 else f"{self.failed} CHECK(S) FAILED"
        print(f"RESULT: {status} ({passed}/{len(self.rows)}) in {elapsed_s:.2f}s")


def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cohen_kappa(pairs: list[tuple[str, str]]) -> float:
    n = len(pairs)
    po = sum(1 for a, b in pairs if a == b) / n
    ca = collections.Counter(a for a, _ in pairs)
    cb = collections.Counter(b for _, b in pairs)
    pe = sum((ca[k] / n) * (cb[k] / n) for k in set(ca) | set(cb))
    return (po - pe) / (1.0 - pe) if pe < 1.0 else float("nan")


def verify_zenodo(zdir: pathlib.Path, sc: Scorecard, skip_weights: bool, with_relscan: bool, expected_shortlist: int) -> None:
    print(f"Verifying Zenodo v1.0.0 folder: {zdir}")
    print("-" * 92)
    sums_p = zdir / "SHA256SUMS"
    if not sc.check(sums_p.is_file(), "01_sha256sums_present", f"exists={sums_p.is_file()}"):
        return

    listed: dict[str, str] = {}
    for ln in sums_p.read_text(encoding="ascii").splitlines():
        if not ln.strip():
            continue
        h, fn = ln.split("  ", 1)
        listed[fn] = h

    missing_files = []
    bad_hashes = []
    checked_n = 0
    for fn, want in sorted(listed.items()):
        if skip_weights and fn == EXPECTED_PKL_NAME and not (zdir / fn).is_file():
            continue
        fp = zdir / fn
        if not fp.is_file():
            missing_files.append(fn)
            continue
        got = sha256_file(fp)
        checked_n += 1
        if got != want:
            bad_hashes.append(fn)
    sc.check(
        not missing_files and not bad_hashes and checked_n > 0,
        "02_sha256_checksums",
        f"verified={checked_n}/{len(listed)} missing={missing_files or 0} mismatch={bad_hashes or 0} sums_sha={sha256_file(sums_p)[:16]}",
    )

    if EXPECTED_PKL_NAME in listed:
        pkl_ok = True
        detail = f"listed_sha={listed[EXPECTED_PKL_NAME][:16]}"
        if not EXPECTED_PKL_SHA256.startswith("PENDING_"):
            pkl_ok = listed[EXPECTED_PKL_NAME] == EXPECTED_PKL_SHA256
            detail += f" matches_pinned={pkl_ok}"
        if skip_weights and not (zdir / EXPECTED_PKL_NAME).is_file():
            detail += " (binary skipped via --skip-weights)"
        sc.check(pkl_ok, "03_weights_sha_pinned", detail)
    else:
        sc.check(skip_weights, "03_weights_sha_pinned", f"{EXPECTED_PKL_NAME} not in SHA256SUMS")

    # Table 15 (46,337)
    t15_rows = list(csv.DictReader((zdir / "15_runlist_classes_v1.csv").open(encoding="utf-8", newline="")))
    t15_by_id = {r["source_id"]: r for r in t15_rows}
    sc.check(
        len(t15_rows) == 46337 and len(t15_by_id) == 46337,
        "04_table15_row_uniqueness",
        f"rows={len(t15_rows)} unique={len(t15_by_id)}",
    )

    cls = dict(collections.Counter(r["candidate_class"] for r in t15_rows))
    signs = dict(collections.Counter(r["event_sign"] for r in t15_rows))
    sc.check(cls == EXPECTED_CLASSES, "05_table15_class_totals", f"A_C={cls.get('TIER_A_COMPLETE')} A_P={cls.get('TIER_A_PARTIAL')} B={cls.get('TIER_B')}")
    sc.check(signs == EXPECTED_SIGNS, "06_table15_event_signs", f"dip={signs.get('dip')} bright={signs.get('brightening')} nvd={signs.get('non_variable_dynamical')}")

    fd = dict(collections.Counter(r["followup_decision"] for r in t15_rows))
    rs18 = sum(1 for r in t15_rows if r["followup_decision"] == "stage3_REMOVE" and r["in_core_1535"] == "1")
    fb_excl = sum(1 for r in t15_rows if r["followup_bucket"] == "excluded_triage_step1")
    s_core = sum(int(r["in_core_1535"]) for r in t15_rows)
    s_rev = sum(int(r["in_review_1914"]) for r in t15_rows)
    s_sh = sum(int(r["in_shortlist"]) for r in t15_rows)
    sc.check(
        fd == EXPECTED_FD and rs18 == 18 and fb_excl == 18691 and s_core == 1535 and s_rev == 1914 and s_sh == expected_shortlist,
        "07_table15_followup_flags",
        f"excl={fb_excl} read_set={46337-fb_excl} core={s_core} rev={s_rev} short={s_sh} rs18={rs18}",
    )

    # Tier A 500/714 + test4_bin_calibrated consistency
    ta = [r for r in t15_rows if r["candidate_class"] in ("TIER_A_COMPLETE", "TIER_A_PARTIAL")]
    ta_t1a_ok = (
        sum(1 for r in ta if r["candidate_class"] == "TIER_A_COMPLETE" and r["test1a_scan_angle"] == "PASSED") == 610
        and sum(1 for r in ta if r["candidate_class"] == "TIER_A_PARTIAL" and r["test1a_scan_angle"] == "NOT_TESTABLE") == 104
    )
    ta_t4u_ok = sum(1 for r in ta if r["test4_unrestricted_result"] == "PASSED" and r["recurrence"] == "REPEATED") == 714
    ta_top = collections.Counter((r["test4_top_level"], r["candidate_class"]) for r in ta)
    ta_cal = collections.Counter((r["test4_bin_calibrated"], r["candidate_class"]) for r in ta)
    bad_cal_vs_top = sum(
        1 for r in t15_rows
        if (r["test4_bin_calibrated"] == "1" and r["test4_top_level"] == "NOT_CALIBRATED")
        or (r["test4_bin_calibrated"] == "0" and r["test4_top_level"] in ("PASSED", "NOT_TESTABLE"))
    )
    sc.check(
        len(ta) == 714 and ta_t1a_ok and ta_t4u_ok and ta_top[("PASSED", "TIER_A_COMPLETE")] == 190
        and ta_top[("PASSED", "TIER_A_PARTIAL")] == 24 and ta_top[("NOT_CALIBRATED", "TIER_A_COMPLETE")] == 420
        and ta_top[("NOT_CALIBRATED", "TIER_A_PARTIAL")] == 80,
        "08_tier_a_500_of_714_rule_parity",
        f"in_bin3=214 (190+24) outside=500 (420+80) t1a_ok={ta_t1a_ok} t4u_rep_ok={ta_t4u_ok}",
    )
    sc.check(
        bad_cal_vs_top == 0 and ta_cal[("1", "TIER_A_COMPLETE")] == 190 and ta_cal[("1", "TIER_A_PARTIAL")] == 24
        and ta_cal[("0", "TIER_A_COMPLETE")] == 420 and ta_cal[("0", "TIER_A_PARTIAL")] == 80,
        "09_table15_test4_bin_calibrated",
        f"conflicts_with_top={bad_cal_vs_top} ta_cal1={ta_cal[('1','TIER_A_COMPLETE')]+ta_cal[('1','TIER_A_PARTIAL')]} ta_cal0={ta_cal[('0','TIER_A_COMPLETE')]+ta_cal[('0','TIER_A_PARTIAL')]}",
    )

    # Table 01 parity
    t01_n = 0
    t01_mismatch = 0
    t01_sids = set()
    with (zdir / "01_candidates_v1.csv").open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            t01_n += 1
            sid = r["source_id"]
            t01_sids.add(sid)
            if sid not in t15_by_id or t15_by_id[sid]["candidate_class"] != r["candidate_class"]:
                t01_mismatch += 1
    sc.check(t01_n == 17929 and len(t01_sids) == 17929 and t01_mismatch == 0, "10_table01_rows_and_class_parity", f"rows={t01_n} unique={len(t01_sids)} mismatch={t01_mismatch}")

    # Table 02, 13, 14 row/unique counts (streaming, fast)
    t02_n, t02_s = 0, set()
    with (zdir / "02_period_sources_v1.csv").open(encoding="utf-8", newline="") as f:
        rd = csv.reader(f); hdr = next(rd); si = hdr.index("source_id")
        for row in rd:
            t02_n += 1; t02_s.add(row[si])
    t13_n, t13_bin = 0, {}
    with (zdir / "13_event_transits_v1.csv").open(encoding="utf-8", newline="") as f:
        rd = csv.reader(f); hdr = next(rd); si = hdr.index("source_id"); bi = hdr.index("gaia_dr4_known_binary_any")
        for row in rd:
            t13_n += 1
            sid = row[si]
            if sid not in t13_bin:
                t13_bin[sid] = (row[bi].lower() == "true")
    ta_sids = {r["source_id"] for r in ta}
    t14_n, t14_s = 0, set()
    ta_t2_pass, ta_t3_pass = 0, 0
    with (zdir / "14_artefact_tests_v1.csv").open(encoding="utf-8", newline="") as f:
        rd = csv.reader(f); hdr = next(rd); si = hdr.index("source_id"); ti = hdr.index("test_number"); ri = hdr.index("result")
        for row in rd:
            t14_n += 1; t14_s.add(row[si])
            if row[si] in ta_sids:
                if row[ti] == "2" and row[ri] == "PASSED":
                    ta_t2_pass += 1
                elif row[ti] == "3" and row[ri] == "PASSED":
                    ta_t3_pass += 1
    sc.check(
        t02_n == 35495 and len(t02_s) == 24203 and t13_n == 155610 and len(t13_bin) == 45569 and t14_n == 278022 and len(t14_s) == 46337,
        "11_tables_02_13_14_counts",
        f"t02={t02_n}/{len(t02_s)} t13={t13_n}/{len(t13_bin)} t14={t14_n}/{len(t14_s)}",
    )
    sc.check(
        ta_t2_pass == 714 and ta_t3_pass == 714,
        "11b_tier_a_test2_test3_table14",
        f"test2_passed={ta_t2_pass}/714 test3_passed={ta_t3_pass}/714",
    )

    # Table 16 (1,914) + Cohen's kappa + cascade + pixel audit
    t16_rows = list(csv.DictReader((zdir / "16_two_family_review_1914_v1.csv").open(encoding="utf-8", newline="")))
    t16_by_id = {r["source_id"]: r for r in t16_rows}
    valid_v = {"worth_closer_look", "unclear", "ordinary_known_type", "artefact_or_noise"}
    both_cov = all(r["reader_a_verdict"] in valid_v and r["reader_b_verdict"] in valid_v for r in t16_rows)
    pairs4 = [(r["reader_a_verdict"], r["reader_b_verdict"]) for r in t16_rows]
    exact4 = sum(1 for a, b in pairs4 if a == b)
    k4 = cohen_kappa(pairs4)
    kw = cohen_kappa([(a == "worth_closer_look", b == "worth_closer_look") for a, b in pairs4])
    bw = sum(1 for a, b in pairs4 if a == "worth_closer_look" and b == "worth_closer_look")
    wva = sum(1 for a, b in pairs4 if {a, b} == {"worth_closer_look", "artefact_or_noise"})
    sc.check(
        len(t16_rows) == 1914 and len(t16_by_id) == 1914 and both_cov and exact4 == 1081
        and round(k4, 3) == 0.342 and round(kw, 3) == 0.414 and bw == 613 and wva == 12,
        "12_table16_agreement_and_kappa",
        f"n={len(t16_rows)} cov100={both_cov} exact={exact4} k4={k4:.3f} kw={kw:.3f} bw={bw} wva={wva}",
    )

    nov = dict(collections.Counter(r["novelty_status"] for r in t16_rows))
    c1281 = [r for r in t16_rows if r["novelty_status"] != "matched_known_or_published"]
    c1144 = [r for r in c1281 if "artefact_or_noise" not in (r["reader_a_verdict"], r["reader_b_verdict"])]
    c804 = [r for r in c1144 if "worth_closer_look" in (r["reader_a_verdict"], r["reader_b_verdict"])]
    c435 = [r for r in c1281 if r["consensus"] == "both_worth"]
    c417 = [
        r for r in c435
        if "D4_NEIGHBOUR_TEST_FAILED" not in (r["triage_flags"] or "")
        and "HINT_artefact-suspected" not in (r["triage_flags"] or "")
    ]
    c410 = [r for r in c417 if r["pixel_audit_verdict"] != "ARTEFACT"]
    sc.check(
        nov == EXPECTED_NOVELTY and (len(c1281), len(c1144), len(c804), len(c435), len(c417), len(c410)) == (1281, 1144, 804, 435, 417, 410),
        "13_deeper_look_cascade",
        f"1914->{len(c1281)}->{len(c1144)}->{len(c804)}->{len(c435)}->{len(c417)}->{len(c410)}",
    )

    pa_all = dict(collections.Counter(r["pixel_audit_verdict"] for r in t16_rows if r["pixel_audit_verdict"]))
    pa_417 = dict(collections.Counter(r["pixel_audit_verdict"] for r in c417 if r["pixel_audit_verdict"]))
    pa_empty_note = sum(1 for r in t16_rows if r["pixel_audit_verdict"] and not (r["pixel_audit_note"] or "").strip())
    sc.check(
        pa_all == {"CLEAN": 27, "CAVEAT": 176, "ARTEFACT": 14}
        and pa_417 == {"CLEAN": 24, "CAVEAT": 149, "ARTEFACT": 7}
        and pa_empty_note == 0,
        "14_pixel_audit_tallies",
        f"all={sum(pa_all.values())} {pa_all} in_417={sum(pa_417.values())} empty_note={pa_empty_note}",
    )

    # documents_v1.zip: rule_comparison.json + OVERLAPS_1931_20261216.csv
    with zipfile.ZipFile(zdir / "documents_v1.zip") as zf:
        znames = sorted(zf.namelist())
        rc = json.loads(zf.read("rule_comparison.json").decode("utf-8"))
        ov_name = [n for n in znames if n.startswith("docs/OVERLAPS_1931_") and n.endswith(".csv")][0]
        ov_rows = list(csv.DictReader(io.StringIO(zf.read(ov_name).decode("utf-8"), newline="")))

    rc_ind = rc["runlist"]["individual"]
    rc_pos = rc["positive"]["individual"]
    rc_neg = rc["negative"]["individual"]
    sc.check(
        rc_ind["TIER_A_COMPLETE"] == 610 and rc_ind["TIER_A_PARTIAL"] == 104 and rc_ind["TIER_B"] == 13628
        and rc_pos["TIER_A_COMPLETE"] + rc_pos["TIER_A_PARTIAL"] == 14 and rc_pos["TIER_B"] == 186
        and rc_neg["TIER_A_COMPLETE"] + rc_neg["TIER_A_PARTIAL"] == 0 and rc_neg["TIER_B"] == 200,
        "15_rule_comparison_and_controls",
        f"pos_A={rc_pos['TIER_A_COMPLETE']+rc_pos['TIER_A_PARTIAL']} pos_B={rc_pos['TIER_B']} neg_A={rc_neg['TIER_A_COMPLETE']+rc_neg['TIER_A_PARTIAL']} neg_B={rc_neg['TIER_B']}",
    )

    ov_sids = {r["source_id"] for r in ov_rows}
    ov_subs = dict(collections.Counter(r["review_subset"] for r in ov_rows))
    allowed_subs = {"core_1518", "extended_380", "tier_a_supplement_16", "core_unrendered"}
    sc.check(
        len(ov_rows) == 1092 and len(ov_sids) == 1092 and set(ov_subs) <= allowed_subs
        and ov_subs.get("core_unrendered") == 17 and (1931 - len(ov_sids)) == 839,
        "16_overlaps_1931_consistency",
        f"rows={len(ov_rows)} unrendered={ov_subs.get('core_unrendered')} unmatched={1931-len(ov_sids)}",
    )

    # Table 17 shortlist integrity
    short_p = zdir / f"17_exploratory_shortlist_{expected_shortlist}_v1.csv"
    t17_rows = list(csv.DictReader(short_p.open(encoding="utf-8", newline="")))
    t17_sids = {r["source_id"] for r in t17_rows}
    sh_in_16 = all(s in t16_by_id and t16_by_id[s]["novelty_status"] == "unmatched_all_checked" for s in t17_sids)
    sh_ov_leak = len(t17_sids & ov_sids)
    sh_bin_leak = sum(1 for s in t17_sids if t13_bin.get(s, False))
    sh_sb_leak = sum(1 for r in t17_rows if r["simbad_matches_2arcsec"] != "0")
    sh_bw = sum(1 for r in t17_rows if r["consensus"] == "both_worth")
    sh_311 = sum(1 for r in t17_rows if r["in_original_311"] == "1")
    sh_pa = dict(collections.Counter(r["pixel_audit_verdict"] for r in t17_rows if r["pixel_audit_verdict"]))
    sc.check(
        len(t17_rows) == expected_shortlist and len(t17_sids) == expected_shortlist
        and sh_in_16 and sh_ov_leak == 0 and sh_bin_leak == 0 and sh_sb_leak == 0
        and sh_311 == 311 and sh_bw == 274 and sh_pa == {"CLEAN": 17, "CAVEAT": 101, "ARTEFACT": 6},
        "17_table17_shortlist_integrity",
        f"n={len(t17_rows)} orig311={sh_311} bw={sh_bw} leaks(ov/bin/sb)={sh_ov_leak}/{sh_bin_leak}/{sh_sb_leak}",
    )

    # generic_gaia_tag_only (400) has 0 Table 13 known-binary leaks (with positive control on Tier A = 675)
    t13_bin_total = sum(1 for v in t13_bin.values() if v)
    ta_bin_n = sum(1 for s in ta_sids if t13_bin.get(s, False))
    gen_bin_leak = sum(1 for r in t16_rows if r["novelty_status"] == "generic_gaia_tag_only" and t13_bin.get(r["source_id"], False))
    sc.check(
        t13_bin_total > 0 and ta_bin_n == 675 and gen_bin_leak == 0,
        "18_generic_400_binary_parity",
        f"t13_known_binary_hits={gen_bin_leak}/400 pos_ctrl_ta={ta_bin_n}/714 pos_ctrl_all={t13_bin_total}",
    )

    if with_relscan:
        rs = ROOT / "release" / "relscan.py"
        if not rs.is_file():
            rs = ROOT / "relscan_pk1896.py"
        with tempfile.TemporaryDirectory() as td:
            out_txt = pathlib.Path(td) / "relscan.txt"
            cmd = [sys.executable, "-I", "-B", str(rs), str(zdir), str(out_txt)]
            if skip_weights:
                cmd.append("--skip-weights")
            if (zdir / EXPECTED_PKL_NAME).is_file() and not EXPECTED_PKL_SHA256.startswith("PENDING_"):
                cmd += ["--expected-pkl-sha", EXPECTED_PKL_SHA256]
            proc = subprocess.run(cmd, capture_output=True, text=True)
            last = (out_txt.read_text(encoding="utf-8").splitlines()[-1] if out_txt.is_file() else (proc.stderr or proc.stdout).strip()[:120])
            sc.check(proc.returncode == 0, "19_relscan_privacy_and_wording", f"rc={proc.returncode} {last}")


def verify_offline(sc: Scorecard) -> None:
    print("Running offline synthetic smoke test & unit test suite")
    print("-" * 92)
    demo = ROOT / "examples" / "synthetic_demo" / "run_demo.py"
    p1 = subprocess.run([sys.executable, "-B", str(demo)], cwd=str(ROOT), capture_output=True, text=True)
    sc.check(p1.returncode == 0, "offline_01_synthetic_demo", f"rc={p1.returncode}")
    if p1.returncode != 0:
        print(p1.stderr[-600:], file=sys.stderr)
    p2 = subprocess.run([sys.executable, "-m", "pytest", "-q", "tests"], cwd=str(ROOT), capture_output=True, text=True)
    tail = (p2.stdout.strip().splitlines() or [""])[-1]
    sc.check(p2.returncode == 0, "offline_02_pytest_suite", f"rc={p2.returncode} {tail}")
    if p2.returncode != 0:
        print((p2.stdout + "\n" + p2.stderr)[-1000:], file=sys.stderr)
    det_tests = [ROOT / "detector_v21" / "test_recal_unit.py", ROOT / "detector_v21" / "test_worker_unit.py"]
    if all(p.is_file() for p in det_tests):
        import os
        env = dict(os.environ, PYTHONPATH=str(ROOT) + os.pathsep + str(ROOT / "detector_v21"))
        p3 = subprocess.run([sys.executable, "-m", "pytest", "-q"] + [str(p) for p in det_tests], cwd=str(ROOT), env=env, capture_output=True, text=True)
        t3 = (p3.stdout.strip().splitlines() or [""])[-1]
        sc.check(p3.returncode == 0, "offline_03_detector_v21_unit", f"rc={p3.returncode} {t3}")
        if p3.returncode != 0:
            print((p3.stdout + "\n" + p3.stderr)[-800:], file=sys.stderr)


def verify_weights(pkl_path: pathlib.Path, sc: Scorecard) -> None:
    print(f"Verifying Detector v2.1 frozen weights bundle: {pkl_path}")
    print("-" * 92)
    if not sc.check(pkl_path.is_file(), "weights_01_file_exists", f"path={pkl_path}"):
        return
    sz = pkl_path.stat().st_size
    got = sha256_file(pkl_path)
    sha_ok = (sz == EXPECTED_PKL_BYTES) and (EXPECTED_PKL_SHA256.startswith("PENDING_") or got == EXPECTED_PKL_SHA256)
    if not sc.check(sha_ok, "weights_02_sha256_before_unpickle", f"bytes={sz} sha={got[:16]} pinned={not EXPECTED_PKL_SHA256.startswith('PENDING_')}"):
        return
    if EXPECTED_PKL_SHA256.startswith("PENDING_"):
        sc.check(False, "weights_03_refuse_unpinned_pickle", "EXPECTED_PKL_SHA256 is not finalized")
        return
    sys.path.insert(0, str(ROOT / "detector_v21"))
    import v2_1_dr4_pipeline_calibrated as pipe  # type: ignore
    bundle = pipe.FrozenV2Bundle.load(pkl_path)
    bundle.verify_integrity()
    sc.check(
        bundle.bundle_version == "v2_1_ultrafine_dr4" and bundle.cut_config_hash == EXPECTED_CUT_CONFIG_HASH,
        "weights_03_bundle_integrity",
        f"version={bundle.bundle_version} cut_hash={bundle.cut_config_hash} w_cnn={bundle.w_cnn}",
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="Verify Gaia DR4 dip candidate catalogue v1.0.0 outputs.")
    ap.add_argument("--offline", action="store_true", help="Run synthetic demo and pytest suite (no dataset download).")
    ap.add_argument("--zenodo-dir", type=pathlib.Path, help="Path to downloaded Zenodo v1.0.0 release folder.")
    ap.add_argument("--skip-weights", action="store_true", help="Allow verifying --zenodo-dir without downloading the 603 MB .pkl.")
    ap.add_argument("--with-relscan", action="store_true", help="Also run release/relscan.py privacy/wording scan on --zenodo-dir.")
    ap.add_argument("--expected-shortlist", type=int, default=575, help="Expected shortlist row count (default 575).")
    ap.add_argument("--verify-weights", type=pathlib.Path, help="Verify SHA-256 and load integrity of the .pkl weights bundle.")
    args = ap.parse_args()
    if not (args.offline or args.zenodo_dir or args.verify_weights):
        ap.print_help()
        return 2
    t0 = time.time()
    sc = Scorecard()
    if args.offline:
        verify_offline(sc)
    if args.zenodo_dir:
        verify_zenodo(args.zenodo_dir, sc, args.skip_weights, args.with_relscan, args.expected_shortlist)
    if args.verify_weights:
        verify_weights(args.verify_weights, sc)
    sc.summary(time.time() - t0)
    return 0 if sc.failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
