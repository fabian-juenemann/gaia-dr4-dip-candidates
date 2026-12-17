"""Build the stage 1 package v1.0.0-stage1-pk1896 on a private cloud box.

Extends pk1894 with the complete two-model exploratory review across all 1,914 unique stars
(gemini-4-neon-xhigh + claude-opus-5-5 xhigh), 100% SIMBAD coverage (1,535 core + 396 extended),
100% offline 2026-12-16 public literature sweep coverage across all 1,931 stars (1,914 + 17 unrendered core),
and the expanded shortlist under owner Option (a) (2026-12-16 22:45:37Z).

Produces 11 public files (10 data/doc/weights files + SHA256SUMS); PKL_PATH and PKL_SHA256 are required:
  - 01_candidates_v1.csv (byte-identical from pk1892)
  - 02_period_sources_v1.csv (byte-identical from pk1892)
  - 13_event_transits_v1.csv (byte-identical from pk1892)
  - 14_artefact_tests_v1.csv (byte-identical from pk1892)
  - 15_runlist_classes_v1.csv (all 46,337 run-list stars, enriched with g_bin, test1a, test4, recurrence, followup flags)
  - 16_two_family_review_1914_v1.csv (all 1,914 reviewed stars, both models + consensus + triage_flags + SIMBAD + pubsweep + pixel audit)
  - 17_exploratory_shortlist_<N>_v1.csv (expanded shortlist, exact N rows, Gaia DR4 source_id, both models + consensus + pixel audit)
  - README.md (updated)
  - documents_v1.zip (8 members: docs/METHODS.md, docs/HIGHLIGHTS.md, docs/OVERLAPS_1931_20261216.csv, docs/COLUMNS.md,
                      docs/COLUMNS_ADDENDUM.md, docs/GLOSSARY.md, prompts/neon.txt, rule_comparison.json)
  - v2_dr4_frozen_bundle_calibrated.pkl (required frozen Detector v2.1 weights bundle, SHA-256 verified)
  - SHA256SUMS

No Gaia source IDs or key-map rows are printed to stdout. Fail closed on any guard mismatch.
"""
import collections, csv, hashlib, json, math, os, re, shutil, sys, zipfile
from pathlib import Path
import pyarrow.parquet as pq

csv.field_size_limit(1 << 26)

PINNED_LARGE = {
    "01_candidates_v1.csv": "446f0ce71afbd82bd7fe37ac0db4ac66a2cfc9b59b4eca03ee3616184e490127",
    "02_period_sources_v1.csv": "9ba9016e711adb93394aea0dd2cfa2ac5bf7b74f349d21faf8e9a936a1fc561c",
    "13_event_transits_v1.csv": "012cb6ab4411daff35fb55dd0bbe0c42030152df8a19342c218e5d96680de80e",
    "14_artefact_tests_v1.csv": "8a5ad520e2d65819aad6d42a56bf8d095813335ace7eb7b33aa4a2442b35d8cc",
}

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

# r882 M7: Verified 1-char OCR typo restricted strictly to (row T29191, field opus_reason) -> T13118 (same page)
OCR_INLINE_FIX_SCOPED = {("T29191", "opus_reason", "T12118"): "T13118"}


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def num(v):
    if v is None or v == "":
        return None
    fv = float(v)
    return None if math.isnan(fv) or math.isinf(fv) else fv


def fmt(v, nd=None):
    if v is None:
        return ""
    return f"{v:.{nd}f}" if nd is not None else str(v)


def main():
    if len(sys.argv) != 7:
        raise SystemExit("usage: build_release_cloud.py IN_DIR RUN_OUT_DIR PK1892_PUB_DIR OUT_DIR PKL_PATH PKL_SHA256")
    in_dir, run_out, pk92, out_dir = (Path(a) for a in sys.argv[1:5])
    pkl_path = Path(sys.argv[5])
    pkl_want_sha = sys.argv[6].strip()
    pub = out_dir / "public"
    checks = out_dir / "checks"
    pub.mkdir(parents=True, exist_ok=False)
    checks.mkdir(parents=True, exist_ok=False)

    cfg = json.loads((in_dir / "build_config.json").read_text(encoding="utf-8"))
    exp_short_n = int(cfg["shortlist_n"])
    short_fname = f"17_exploratory_shortlist_{exp_short_n}_v1.csv"
    sim_396_date = cfg["simbad_396_date"]
    exp_hl_placeholders = int(cfg["highlights_placeholder_count"])

    # 1. Copy and verify the 4 unchanged frozen core CSVs from pk1892
    for fn, want_sha in PINNED_LARGE.items():
        dst = pub / fn
        shutil.copyfile(pk92 / fn, dst)
        got = sha256_file(dst)
        if got != want_sha:
            raise SystemExit(f"STOP SHA mismatch for {fn}: {got} != {want_sha}")
    print("RES_STEP1_LARGE_FILES_OK count=4")

    # 2. Load private T-key -> Gaia source_id map & story S-key -> T-key map
    tkr = list(csv.DictReader((in_dir / "keymap_all.csv").open(encoding="utf-8", newline="")))
    kts = [c for c in tkr[0] if all(re.match(r"^T\d+$", r[c] or "") for r in tkr)]
    if len(kts) != 1 or "source_id" not in tkr[0]:
        raise SystemExit("STOP unexpected keymap columns")
    t2s = {r[kts[0]].strip(): r["source_id"].strip() for r in tkr}
    if len(t2s) != len(set(t2s.values())):
        raise SystemExit("STOP duplicate source_id in keymap")
    s2t = {r["skey"].strip(): r["tkey"].strip() for r in csv.DictReader((in_dir / "story_tkeys.csv").open(encoding="utf-8", newline=""))}
    print(f"RES_KEYMAP_OK rows={len(t2s)} s2t={len(s2t)}")

    # 3. Build enriched 15_runlist_classes_v1.csv (46,337 rows)
    tiers_tbl = pq.read_table(run_out / "tiers/tiers.parquet").to_pylist()
    tiers_by_id = {}
    for r in tiers_tbl:
        sid = str(r["source_id"]).strip()
        if sid in tiers_by_id:
            raise SystemExit("STOP duplicate source_id in tiers.parquet")
        tiers_by_id[sid] = r
    if len(tiers_by_id) != 46337:
        raise SystemExit(f"STOP tiers count {len(tiers_by_id)} != 46337")

    # Load full-run-list source G mag, events recurrence/n_marked, and Tests 1 & 4 for all 46,337 stars
    esa_all = {str(r["source_id"]): r for r in pq.read_table(run_out / "esa/source.parquet").to_pylist()}
    ev_all = {str(r["source_id"]): r for r in pq.read_table(
        run_out / "events/sources.parquet",
        columns=["source_id", "recurrence", "n_marked", "n_episodes", "n_distinct_scans", "t_first_marked", "t_last_marked", "g_event_depth_error"],
    ).to_pylist()}
    t14_all = pq.read_table(
        run_out / "tests/tests.parquet",
        columns=["source_id", "test_number", "result", "details_json"],
    ).to_pylist()
    t1a_all = {}; t4_top_all = {}; t4_unres_all = {}
    for r in t14_all:
        sid = str(r["source_id"])
        tn = int(r["test_number"])
        if tn == 1 and r.get("details_json"):
            dj = json.loads(r["details_json"]) if isinstance(r["details_json"], str) else r["details_json"]
            if isinstance(dj, dict) and isinstance(dj.get("test_1a"), dict):
                t1a_all[sid] = str(dj["test_1a"].get("result") or "")
        elif tn == 4:
            top = str(r.get("result") or "")
            t4_top_all[sid] = top
            unres = ""
            if r.get("details_json"):
                dj = json.loads(r["details_json"]) if isinstance(r["details_json"], str) else r["details_json"]
                if isinstance(dj, dict):
                    unres = str(dj.get("unrestricted_result") or "")
            if not unres and top in ("PASSED", "FAILED", "NOT_TESTABLE"):
                unres = top
            t4_unres_all[sid] = unres

    # Load exploratory triage buckets & decisions (keys-only -> mapped via keymap)
    s2k = {sid: k for k, sid in t2s.items()}
    rs_all = {r["key"]: r for r in csv.DictReader((in_dir / "read_set_2006.csv").open(encoding="utf-8", newline=""))}
    st2_dec = {r["key"]: r.get("action", "") for r in csv.DictReader((in_dir / "stage2_decision_0003.csv").open(encoding="utf-8", newline=""))}
    st3_dec = {r["key"]: r.get("action", "") for r in csv.DictReader((in_dir / "stage3_decision_0000.csv").open(encoding="utf-8", newline=""))}
    pln_dec = {r["key"]: r.get("action", "") for r in csv.DictReader((in_dir / "plain_decision_2320.csv").open(encoding="utf-8", newline=""))}
    rev_keys_set = {r["key"] for r in csv.DictReader((in_dir / "review_1914_keys.csv").open(encoding="utf-8", newline=""))}
    short_keys_set = {r["key"] for r in csv.DictReader((in_dir / "review_1914_keys.csv").open(encoding="utf-8", newline="")) if r["in_shortlist"] == "1"}
    core_keys_set = {r["key"] for r in csv.DictReader((in_dir / "keys_1931.csv").open(encoding="utf-8", newline="")) if r["in_core"] == "1"}

    def g_bin_label(gm):
        if gm is None: return ""
        if 10.0 < gm <= 13.0: return "10-13"
        if 13.0 < gm <= 15.0: return "13-15"
        if 15.0 < gm <= 16.0: return "15-16"
        if 16.0 < gm <= 17.0: return "16-17"
        return "outside_10_17"

    TEST4_COVERED_MAX_G = 15.99969482421875  # exact float32 upper edge of calibrated Bin 3 K4 coverage
    cls_counts = collections.Counter()
    sign_counts = collections.Counter()
    fb_counts = collections.Counter()
    fd_counts = collections.Counter()
    gbin_counts = collections.Counter()
    t4cal_counts = collections.Counter()
    ta_t4cal_counts = collections.Counter()
    t15_flags_sum = collections.Counter()
    t15_stage3_rem_core = 0
    with (pub / "15_runlist_classes_v1.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow([
            "source_id", "candidate_class", "event_sign", "class_reason",
            "g_bin", "recurrence", "n_marked_transits",
            "test1a_scan_angle", "test4_top_level", "test4_unrestricted_result", "test4_bin_calibrated",
            "followup_bucket", "followup_decision", "in_core_1535", "in_review_1914", "in_shortlist",
        ])
        for sid in sorted(tiers_by_id, key=lambda x: int(x)):
            r = tiers_by_id[sid]
            cc = str(r.get("candidate_class") or "").strip()
            es = str(r.get("event_sign") or "").strip()
            cr = str(r.get("class_reason") or "").strip().replace("\u2014", "-").replace("\u2013", "-")
            gm = num(esa_all.get(sid, {}).get("phot_g_mean_mag"))
            evr = ev_all.get(sid, {})
            rec = str(evr.get("recurrence") or "")
            nmk = str(evr.get("n_marked") if evr.get("n_marked") is not None else 0)
            tk = s2k.get(sid, "")
            rsr = rs_all.get(tk) if tk else None
            fb = rsr["bucket"] if rsr else "excluded_triage_step1"
            fd = ""
            if tk in st3_dec: fd = f"stage3_{st3_dec[tk]}"
            elif tk in st2_dec: fd = f"stage2_{st2_dec[tk]}"
            elif tk in pln_dec: fd = f"plain_{pln_dec[tk]}"
            t4_top = t4_top_all.get(sid, "")
            # Fix pk1895 bug: Table 14 details_json omits bin_calibrated on PASSED/FAILED/NOT_TESTABLE rows
            # and sets bin_calibrated=True on the 7 Bin 3 stars in (15.99969482421875, 16.0] that were masked
            # as NOT_CALIBRATED. Compute directly from the exact float32 coverage bound and cross-check t4_top.
            t4_cal = 1 if (gm is not None and 15.0 < gm <= TEST4_COVERED_MAX_G) else 0
            if t4_cal == 1 and t4_top not in ("PASSED", "FAILED", "NOT_TESTABLE"):
                raise SystemExit(f"STOP test4_bin_calibrated=1 disagrees with top-level {t4_top!r} (gm={gm})")
            # Note: FAILED outcomes are intentionally preserved outside (15, 15.99969482421875] to retain adversarial vetoes;
            # only PASSED and NOT_TESTABLE are masked to NOT_CALIBRATED.
            if t4_cal == 0 and t4_top in ("PASSED", "NOT_TESTABLE"):
                raise SystemExit(f"STOP test4_bin_calibrated=0 disagrees with top-level {t4_top} (gm={gm})")
            w.writerow([
                sid, cc, es, cr,
                g_bin_label(gm), rec, nmk,
                t1a_all.get(sid, "NOT_TESTABLE"), t4_top, t4_unres_all.get(sid, ""), t4_cal,
                fb, fd, int(tk in core_keys_set), int(tk in rev_keys_set), int(tk in short_keys_set),
            ])
            t4cal_counts[str(t4_cal)] += 1
            if cc in ("TIER_A_COMPLETE", "TIER_A_PARTIAL"):
                ta_t4cal_counts[f"{cc}_cal{t4_cal}"] += 1
            cls_counts[cc] += 1
            sign_counts[es] += 1
            fb_counts[fb] += 1
            fd_counts[fd] += 1
            gb = g_bin_label(gm)
            if not gb:
                raise SystemExit("STOP empty g_bin for a run-list star")
            gbin_counts[gb] += 1
            if tk in core_keys_set: t15_flags_sum["in_core_1535"] += 1
            if tk in rev_keys_set: t15_flags_sum["in_review_1914"] += 1
            if tk in short_keys_set: t15_flags_sum["in_shortlist"] += 1
            if fd == "stage3_REMOVE" and tk in core_keys_set:
                t15_stage3_rem_core += 1
    if dict(cls_counts) != EXPECTED_CLASSES or dict(sign_counts) != EXPECTED_SIGNS:
        raise SystemExit(f"STOP class/sign mismatch: {dict(cls_counts)} / {dict(sign_counts)}")
    EXPECTED_FD_COUNTS = {
        "": 26851, "plain_DROP": 18, "plain_LIFT": 2836, "plain_ORDINARY": 11330, "plain_SET_ASIDE": 879,
        "stage2_DROP": 1558, "stage2_KEEP": 1042, "stage2_SET_ASIDE": 968, "stage3_KEEP": 393, "stage3_REMOVE": 462,
    }
    if dict(fd_counts) != EXPECTED_FD_COUNTS or t15_stage3_rem_core != 18:
        raise SystemExit(f"STOP followup_decision mismatch: {dict(fd_counts)} rs18={t15_stage3_rem_core}")
    if t15_flags_sum["in_core_1535"] != 1535 or t15_flags_sum["in_review_1914"] != 1914 or t15_flags_sum["in_shortlist"] != exp_short_n:
        raise SystemExit(f"STOP Table 15 flag sums mismatch: {dict(t15_flags_sum)}")
    if fb_counts["excluded_triage_step1"] != 18691 or (46337 - fb_counts["excluded_triage_step1"]) != 27646:
        raise SystemExit(f"STOP Table 15 bucket split mismatch: excl={fb_counts['excluded_triage_step1']}")
    if dict(ta_t4cal_counts) != {"TIER_A_COMPLETE_cal1": 190, "TIER_A_PARTIAL_cal1": 24, "TIER_A_COMPLETE_cal0": 420, "TIER_A_PARTIAL_cal0": 80}:
        raise SystemExit(f"STOP Tier A test4_bin_calibrated split mismatch: {dict(ta_t4cal_counts)}")
    print("RES_STEP3_CLASSES_46337_OK", json.dumps(dict(cls_counts), sort_keys=True), "buckets=", len(fb_counts))

    # Helper to replace internal T##### and S### references inside model notes with exact Gaia DR4 source_ids
    inline_sub_count = 0
    ocr_scoped_hits = 0
    def sub_internal_keys(txt, row_key="", field_name=""):
        nonlocal inline_sub_count, ocr_scoped_hits
        if not txt:
            return ""
        txt = txt.replace("\u2014", "-").replace("\u2013", "-").replace("\u2212", "-")
        txt = txt.replace("\u2192", "->").replace("\u2190", "<-").replace("\u00b1", "+-").replace("\u2265", ">=").replace("\u2264", "<=")
        def rt(m):
            nonlocal inline_sub_count, ocr_scoped_hits
            raw_tk = m.group(0)
            tk = OCR_INLINE_FIX_SCOPED.get((row_key, field_name, raw_tk), raw_tk)
            if tk != raw_tk:
                ocr_scoped_hits += 1
            if tk not in t2s:
                raise SystemExit(f"STOP unknown inline T-key {tk}")
            inline_sub_count += 1
            return f"Gaia DR4 {t2s[tk]}"
        def rs_fn(m):
            nonlocal inline_sub_count
            sk = m.group(0)
            if sk not in s2t:
                return sk  # only replace actual story keys S001..S319
            tk = s2t[sk]
            if tk not in t2s:
                raise SystemExit(f"STOP unknown inline S-key target {sk}->{tk}")
            inline_sub_count += 1
            return f"Gaia DR4 {t2s[tk]}"
        txt = re.sub(r"\bT\d{5}\b", rt, txt)
        txt = re.sub(r"\bS\d{3}\b", rs_fn, txt)
        return txt

    # Load Table 01 also_reported_in and verify candidate_class parity
    also_rep_by_sid = {}
    t01_rows = 0
    with (pub / "01_candidates_v1.csv").open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            t01_rows += 1
            sid = r["source_id"].strip()
            if sid not in tiers_by_id:
                raise SystemExit("STOP Table 01 source_id missing from tiers.parquet")
            if r["candidate_class"].strip() != str(tiers_by_id[sid].get("candidate_class") or "").strip():
                raise SystemExit("STOP Table 01 candidate_class mismatch")
            ar_val = (r.get("also_reported_in") or "").strip()
            if ar_val:
                also_rep_by_sid[sid] = ar_val.replace("\u2014", "-").replace("\u2013", "-")
    if t01_rows != 17929:
        raise SystemExit(f"STOP Table 01 rows {t01_rows} != 17929")

    # Load merged 1,914 review rows & shortlist keys & 1,931 metadata
    rev_in = list(csv.DictReader((in_dir / "review_1914_keys.csv").open(encoding="utf-8", newline="")))
    if len(rev_in) != 1914:
        raise SystemExit(f"STOP review_1914_keys rows {len(rev_in)} != 1914")
    short_in = [r for r in rev_in if r["in_shortlist"] == "1"]
    if len(short_in) != exp_short_n:
        raise SystemExit(f"STOP shortlist count {len(short_in)} != {exp_short_n}")

    # Load auxiliary per-star tables (available for core 1,535; optional for extended 396)
    sa = {r["key"]: r for r in csv.DictReader((in_dir / "stageA_2011.csv").open(encoding="utf-8", newline=""))}
    sa3 = {r["key"]: r for r in csv.DictReader((in_dir / "stageA3v2_2013b.csv").open(encoding="utf-8", newline=""))}
    at = {r["key"]: r for r in csv.DictReader((in_dir / "atlas_eval_full1_0820.csv").open(encoding="utf-8", newline=""))}
    rs_map = {r["key"]: r for r in csv.DictReader((in_dir / "read_set_2006.csv").open(encoding="utf-8", newline=""))}

    # Load SIMBAD for all 1,931 (1,535 + 396)
    sb = {}
    for fn, batch in (("simbad_tief_0236.csv", "core_1535"), ("simbad_396.csv", "extended_396")):
        for r in csv.DictReader((in_dir / fn).open(encoding="utf-8", newline="")):
            sb[r["key"]] = dict(r, batch=batch)
    if len(sb) != 1931:
        raise SystemExit(f"STOP SIMBAD merged rows {len(sb)} != 1931")

    # Map all 1,931 keys to source_ids & read filtered parquets
    k1931_rows = list(csv.DictReader((in_dir / "keys_1931.csv").open(encoding="utf-8", newline="")))
    if len(k1931_rows) != 1931:
        raise SystemExit(f"STOP keys_1931 rows {len(k1931_rows)} != 1931")
    all_1931_keys = sorted(r["key"] for r in k1931_rows)
    all_sids = {k: t2s[k] for k in all_1931_keys}
    if len(set(all_sids.values())) != 1931:
        raise SystemExit("STOP duplicate source_id in 1931")
    sid_ints = [int(s) for s in all_sids.values()]

    def read_1931(rel_path):
        tbl = pq.read_table(run_out / rel_path, filters=[("source_id", "in", sid_ints)]).to_pylist()
        return {str(r["source_id"]): r for r in tbl}

    esa = read_1931("esa/source.parquet")
    ev = read_1931("events/sources.parquet")
    ft = read_1931("dip_features/features.parquet")
    bina = read_1931("ai_review/dr4_binary.parquet")
    nov = read_1931("novelty/sources.parquet")
    cev = read_1931("novelty_dr4/candidate_events.parquet")
    mcols = [c for c in next(iter(cev.values())).keys() if c.endswith("_match_count")] if cev else []

    test_rows = pq.read_table(
        run_out / "tests/tests.parquet",
        filters=[("source_id", "in", sid_ints)],
        columns=["source_id", "test_number", "result", "details_json"],
    ).to_pylist()
    tres = collections.defaultdict(dict)
    t1a = {}
    for r in test_rows:
        sid = str(r["source_id"])
        tn = int(r["test_number"])
        tres[sid][tn] = str(r.get("result") or "")
        if tn == 1 and r.get("details_json"):
            dj = json.loads(r["details_json"]) if isinstance(r["details_json"], str) else r["details_json"]
            if isinstance(dj, dict) and isinstance(dj.get("test_1a"), dict):
                t1a[sid] = str(dj["test_1a"].get("result") or "")

    # Compute t_deepest_event and maxsig for the 1,931 stars from events/marked.parquet
    mk_rows = pq.read_table(
        run_out / "events/marked.parquet",
        filters=[("source_id", "in", sid_ints)],
        columns=["source_id", "g_time", "g_depth", "g_depth_error"],
    ).to_pylist()
    t_deep_by_sid = {}
    maxsig_by_sid = {}
    for mr in mk_rows:
        sid = str(mr["source_id"])
        gd = num(mr.get("g_depth"))
        ge = num(mr.get("g_depth_error"))
        gt = num(mr.get("g_time"))
        if gd is not None and gt is not None:
            prev = t_deep_by_sid.get(sid)
            if prev is None or abs(gd) > prev[0]:
                t_deep_by_sid[sid] = (abs(gd), gt)
        if gd is not None and ge is not None and ge > 0:
            sg = abs(gd) / ge
            if sg > maxsig_by_sid.get(sid, -1.0):
                maxsig_by_sid[sid] = sg

    # r882 M8: Mandatory third-pass pixel audit CSV; strictly require non-empty English note_en (NO note_de fallback)
    pa_p = in_dir / "pixel_audit.csv"
    if not pa_p.is_file():
        raise SystemExit("STOP mandatory pixel_audit.csv missing")
    pa_map = {}
    pa_counts = collections.Counter()
    for r in csv.DictReader(pa_p.open(encoding="utf-8", newline="")):
        rk = r["key"].strip()
        rv = (r.get("verdict") or "").strip()
        rn = (r.get("note_en") or "").strip()
        if rv not in ("CLEAN", "CAVEAT", "ARTEFACT"):
            raise SystemExit(f"STOP invalid pixel_audit verdict for {rk}: {rv!r}")
        if not rn:
            raise SystemExit(f"STOP empty note_en in pixel_audit.csv for {rk}")
        if rk in pa_map:
            raise SystemExit(f"STOP duplicate key in pixel_audit.csv: {rk}")
        pa_map[rk] = (rv, rn)
        pa_counts[rv] += 1
    if len(pa_map) != 217 or dict(pa_counts) != {"CLEAN": 27, "CAVEAT": 176, "ARTEFACT": 14}:
        raise SystemExit(f"STOP pixel_audit tally mismatch: n={len(pa_map)} {dict(pa_counts)}")
    if not (set(pa_map) <= rev_keys_set):
        raise SystemExit(f"STOP pixel_audit contains keys outside review_1914: {sorted(set(pa_map) - rev_keys_set)[:5]}")

    def pub_subset(s):
        return {"tief1": "core_1518", "e1p262": "extended_380", "ta_extra": "tier_a_supplement_16"}.get(s, s)

    def pub_cons(c):
        return {"single_worth_neon": "single_worth_reader_a", "single_worth_opus": "single_worth_reader_b"}.get(c, c)

    def pub_basis(b):
        return b.replace("tief1", "core_1518").replace("e1p262", "extended_380").replace("ta_extra", "tier_a_supplement_16").replace("single_worth_neon", "single_worth_reader_a").replace("single_worth_opus", "single_worth_reader_b")

    # 4. Build 17_exploratory_shortlist_<N>_v1.csv (exact N rows)
    short_sids = {all_sids[r["key"]] for r in short_in}
    # r882 M6 / L-1: Fail-closed row-presence + Table 13 binary parity (OR across all transits) + VSX missing-reason guard on shortlist
    all_sids_set = set(all_sids.values())
    t13_bin_by_sid = {}
    with (pub / "13_event_transits_v1.csv").open(encoding="utf-8", newline="") as f13:
        for r13 in csv.DictReader(f13):
            sid13 = r13["source_id"].strip()
            if sid13 in all_sids_set:
                is_b = (r13.get("gaia_dr4_known_binary_any", "").strip().lower() == "true")
                t13_bin_by_sid[sid13] = t13_bin_by_sid.get(sid13, False) or is_b
    t13_bin_pos_ctrl = sum(1 for v in t13_bin_by_sid.values() if v)
    if t13_bin_pos_ctrl == 0:
        raise SystemExit("STOP Table 13 gaia_dr4_known_binary_any positive control failed (0 true rows parsed)")
    non_unmatched_short = [r["key"] for r in short_in if r.get("novelty_status") != "unmatched_all_checked"]
    if non_unmatched_short:
        raise SystemExit(f"STOP shortlist contains non-unmatched_all_checked: {non_unmatched_short[:5]}")
    miss_nov = sum(1 for s in short_sids if s not in nov)
    miss_bin = sum(1 for s in short_sids if s not in bina)
    miss_t13 = sum(1 for s in short_sids if s not in t13_bin_by_sid)
    vsx_miss_reason = sum(1 for s in short_sids if (nov.get(s, {}).get("novelty_vsx_missing_reason") or "").strip())
    vsx_null = sum(1 for s in short_sids if s in nov and num(nov[s].get("novelty_vsx_n_matches")) is None)
    if miss_nov or miss_bin or miss_t13 or vsx_miss_reason or vsx_null:
        raise SystemExit(f"STOP shortlist coverage gap: miss_nov={miss_nov} miss_bin={miss_bin} miss_t13={miss_t13} vsx_miss_reason={vsx_miss_reason} vsx_null={vsx_null}")
    bin_hits = sum(1 for s in short_sids if bool(bina[s].get("gaia_dr4_known_binary_any")) or bool(bina[s].get("gaia_dr4_veb")) or t13_bin_by_sid[s])
    vsx_hits = sum(1 for s in short_sids if num(nov[s].get("novelty_vsx_n_matches")) > 0)
    ar_hits = sum(1 for s in short_sids if s in also_rep_by_sid)
    if bin_hits or vsx_hits or ar_hits:
        raise SystemExit(f"STOP shortlist known-list leak: bin={bin_hits} vsx={vsx_hits} also_rep={ar_hits}")
    # r882 M4 / M-5: Fail-closed guard on generic_gaia_tag_only (400): all present, 0 binary, 0 VSX, 0 KNOWN_EB
    gen_rows = [r for r in rev_in if r["novelty_status"] == "generic_gaia_tag_only"]
    if len(gen_rows) != 400:
        raise SystemExit(f"STOP generic_gaia_tag_only count {len(gen_rows)} != 400")
    gen_sids = [all_sids[r["key"]] for r in gen_rows]
    g_miss_nov = sum(1 for s in gen_sids if s not in nov)
    g_miss_bin = sum(1 for s in gen_sids if s not in bina)
    g_miss_t13 = sum(1 for s in gen_sids if s not in t13_bin_by_sid)
    g_vsx_mr = sum(1 for s in gen_sids if s in nov and (nov[s].get("novelty_vsx_missing_reason") or "").strip())
    g_vsx_null = sum(1 for s in gen_sids if s in nov and num(nov[s].get("novelty_vsx_n_matches")) is None)
    if g_miss_nov or g_miss_bin or g_miss_t13 or g_vsx_mr or g_vsx_null:
        raise SystemExit(f"STOP generic_400 coverage gap: nov={g_miss_nov} bin={g_miss_bin} t13={g_miss_t13} vsx_mr={g_vsx_mr} vsx_null={g_vsx_null}")
    gen_t13_bin = sum(1 for s in gen_sids if t13_bin_by_sid[s] or bool(bina[s].get("gaia_dr4_known_binary_any")) or bool(bina[s].get("gaia_dr4_veb")))
    gen_vsx_hits = sum(1 for s in gen_sids if num(nov[s].get("novelty_vsx_n_matches")) > 0)
    gen_known_eb = sum(1 for r in gen_rows if "KNOWN_EB" in (r.get("triage_flags") or ""))
    gen_pub_hits = sum(1 for r in gen_rows if int(r.get("pubsweep_20261216_n") or 0) > 0)
    gen_ar_hits = sum(1 for r in gen_rows if (r.get("table01_also_reported_in") or "").strip())
    gen_typed_sb = sum(1 for r in gen_rows if (r.get("simbad_types") or "").strip() not in ("", "*", "PM*"))
    gen_keys = [r["key"] for r in gen_rows]
    gen_nov_present = len(gen_sids) - g_miss_nov
    if gen_t13_bin or gen_vsx_hits or gen_known_eb or gen_pub_hits or gen_ar_hits or gen_typed_sb:
        raise SystemExit(f"STOP generic_gaia_tag_only leak: t13_bin={gen_t13_bin} vsx={gen_vsx_hits} known_eb={gen_known_eb} pub={gen_pub_hits} ar={gen_ar_hits} typed_sb={gen_typed_sb}")

    cols_short = [
        "source_id", "category", "consensus", "in_original_311", "review_subset", "plot_format", "inclusion_basis",
        "shape_group_id", "shape_group_name", "reader_a_mentions_eclipse", "either_mentions_eclipse",
        "candidate_class", "event_sign", "ra_icrs_deg", "dec_icrs_deg", "ref_epoch", "pmra", "pmdec",
        "parallax", "parallax_error", "ruwe", "phot_g_mean_mag", "bp_rp", "abs_g", "distance_pc",
        "g_depth", "g_depth_error", "maxsig", "duration_min_d",
        "t_first_event", "t_last_event", "t_deepest_event", "n_marked_transits", "n_episodes", "n_distinct_scans",
        "test1a_scan_angle", "test2_neighbour", "test3_moving_object", "test4_time_cluster", "test4_unrestricted_result",
        "stage_a_colour", "stage_a_neighbour", "stage_a_periodicity", "triage_flags", "dr4_special_tables",
        "simbad_matches_2arcsec", "simbad_query_batch", "simbad_query_date", "simbad_mirror", "simbad_data_through",
        "pubsweep_date", "atlas_label", "atlas_covers_gaia_mark", "atlas_low_at_gaia_mark",
        "reader_a_verdict", "reader_a_feature", "reader_a_reason", "reader_a_model", "reader_a_read_date",
        "reader_b_verdict", "reader_b_feature", "reader_b_reason", "reader_b_model", "reader_b_mode", "reader_b_read_date", "reader_b_key_repaired",
        "pixel_audit_verdict", "pixel_audit_note", "selection_basis",
    ]
    cat_order = {"unusual": 0, "unusual_two_family": 1, "eclipse_like_ordinary": 2}
    cons_order = {"both_worth": 0, "single_worth_neon": 1, "single_worth_opus": 2, "worth_vs_artefact": 3}
    short_out = []
    special_counter = collections.Counter()
    short_test_tally = {t: collections.Counter() for t in ("t1a", "t2", "t3", "t4_top", "t4_unres")}
    for r in short_in:
        k = r["key"]
        sid = all_sids[k]
        sbr = sb[k]
        if int(sbr["simbad_n"] or 0) != 0:
            raise SystemExit(f"STOP shortlist SIMBAD nonzero: {k}")
        if int(r["pubsweep_20261216_n"]) != 0 or int(r["in_gaia_table_mirror"]) != 0:
            raise SystemExit(f"STOP shortlist pubsweep/mirror nonzero: {k}")
        tr = tiers_by_id[sid]
        er = esa.get(sid, {})
        evr = ev.get(sid, {})
        ftr = ft.get(sid, {})
        plx, plxe = num(er.get("parallax")), num(er.get("parallax_error"))
        gmag = num(er.get("phot_g_mean_mag"))
        dist_pc = (1000.0 / plx) if (plx and plxe and plx > 0 and plx / plxe >= 5.0) else None
        abs_g = (gmag - 5.0 * math.log10(dist_pc) + 5.0) if (dist_pc is not None and gmag is not None) else None
        cr = cev.get(sid, {})
        specs = sorted(m[4:-12] if m.startswith("dr4_") else m[:-12] for m in mcols if (num(cr.get(m)) or 0) > 0)
        for sp in specs:
            special_counter[sp] += 1
        ar = at.get(k)
        if ar:
            alabel = ar["atlas_label"]
            acov = "" if alabel == "ATLAS_MISSING" else ("true" if str(ar["covers_gaia_mark"]).lower() in ("1", "true") else "false")
            alow = "" if alabel == "ATLAS_MISSING" else ("true" if str(ar["low_at_gaia_mark"]).lower() in ("1", "true") else "false")
        else:
            alabel, acov, alow = "ATLAS_MISSING", "", ""
        sq_date = "2026-12-16" if sbr["batch"] == "core_1535" else sim_396_date
        sar = sa.get(k, {})
        sa3r = sa3.get(k, {})
        t1a_v = t1a.get(sid, "NOT_TESTABLE")
        t2_v = tres[sid].get(2, "")
        t3_v = tres[sid].get(3, "")
        t4_v = tres[sid].get(4, "")
        t4u_v = t4_unres_all.get(sid, "")
        short_test_tally["t1a"][t1a_v] += 1
        short_test_tally["t2"][t2_v] += 1
        short_test_tally["t3"][t3_v] += 1
        short_test_tally["t4_top"][t4_v] += 1
        short_test_tally["t4_unres"][t4u_v] += 1
        pformat = "2panel" if r["review_subset"] == "ta_extra" else "3panel"
        pav, pan = pa_map.get(k, ("", ""))
        gd_err = num(ftr.get("g_depth_error")) if num(ftr.get("g_depth_error")) is not None else num(evr.get("g_event_depth_error"))
        td_pair = t_deep_by_sid.get(sid)
        short_out.append((
            cons_order.get(r["consensus"], 9),
            cat_order.get(r["shortlist_category"], 9),
            int(sid),
            [
                sid, r["shortlist_category"], pub_cons(r["consensus"]), r["in_original_311"], pub_subset(r["review_subset"]), pformat, pub_basis(r["inclusion_basis"]),
                r["shape_group_id"], r["shape_group_name"], r["neon_mentions_eclipse"], r["either_mentions_eclipse"],
                str(tr.get("candidate_class") or ""), str(tr.get("event_sign") or ""),
                fmt(num(er.get("ra")), 7), fmt(num(er.get("dec")), 7), fmt(num(er.get("ref_epoch")), 2),
                fmt(num(er.get("pmra")), 3), fmt(num(er.get("pmdec")), 3),
                fmt(plx, 4), fmt(plxe, 4), fmt(num(er.get("ruwe")), 3),
                fmt(gmag, 4), fmt(num(er.get("bp_rp")), 4), fmt(abs_g, 3), fmt(dist_pc, 1),
                fmt(num(ftr.get("g_depth")), 5), fmt(gd_err, 5), fmt(maxsig_by_sid.get(sid), 2), fmt(num(ftr.get("duration_min_d")), 3),
                fmt(num(evr.get("t_first_marked")), 4), fmt(num(evr.get("t_last_marked")), 4), fmt(td_pair[1] if td_pair else None, 4),
                str(evr.get("n_marked") if evr.get("n_marked") is not None else ""),
                str(evr.get("n_episodes") if evr.get("n_episodes") is not None else ""),
                str(evr.get("n_distinct_scans") if evr.get("n_distinct_scans") is not None else ""),
                t1a_v, t2_v, t3_v, t4_v, t4u_v,
                sar.get("colour", ""), sar.get("neighbour", ""), sa3r.get("period", ""),
                r["triage_flags"], ";".join(specs),
                "0", sbr["batch"], sq_date, "CfA", "2026-10-14",
                "2026-12-16", alabel, acov, alow,
                r["neon_verdict"], sub_internal_keys(r["neon_feature"], k, "neon_feature"), sub_internal_keys(r["neon_reason"], k, "neon_reason"),
                "gemini-4-neon-xhigh" if r["neon_verdict"] != "none" else "",
                "2026-12-16" if r["neon_verdict"] != "none" else "",
                r["opus_verdict"], sub_internal_keys(r["opus_feature"], k, "opus_feature"), sub_internal_keys(r["opus_reason"], k, "opus_reason"),
                "claude-opus-5-5-xhigh", r["opus_mode"], "2026-12-16", r["opus_key_repaired"],
                pav, sub_internal_keys(pan, k, "pixel_audit_note") if pan else "",
                "after_data_two_family_exploratory_triage",
            ],
        ))
    short_out.sort(key=lambda x: (x[0], x[1], x[2]))
    with (pub / short_fname).open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(cols_short)
        for _, _, _, row in short_out:
            w.writerow(row)
    print(f"RES_STEP4_SHORTLIST_OK file={short_fname} rows={len(short_out)} dr4_special={dict(special_counter)}")

    # 4b. Build 16_two_family_review_1914_v1.csv (all 1,914 reviewed stars)
    cols_1914 = [
        "source_id", "review_subset", "plot_format", "in_shortlist", "in_original_311",
        "shortlist_category", "consensus", "novelty_status", "either_mentions_eclipse",
        "candidate_class", "event_sign", "ra_icrs_deg", "dec_icrs_deg", "ref_epoch", "pmra", "pmdec",
        "parallax", "parallax_error", "ruwe", "phot_g_mean_mag", "bp_rp", "abs_g", "distance_pc",
        "g_depth", "g_depth_error", "maxsig", "duration_min_d",
        "t_first_event", "t_last_event", "t_deepest_event", "n_marked_transits", "n_episodes", "n_distinct_scans",
        "test1a_scan_angle", "test2_neighbour", "test3_moving_object", "test4_time_cluster", "test4_unrestricted_result",
        "gaia_and_vsx_flags", "dr4_special_tables", "triage_flags", "table01_also_reported_in",
        "simbad_query_batch", "simbad_query_date", "simbad_matches_2arcsec", "simbad_types", "simbad_max_nbref",
        "pubsweep_20261216_n", "pubsweep_20261216_refs", "in_gaia_table_mirror",
        "reader_a_verdict", "reader_a_feature", "reader_a_reason", "reader_a_model", "reader_a_read_date",
        "reader_b_verdict", "reader_b_feature", "reader_b_reason", "reader_b_model", "reader_b_mode", "reader_b_read_date", "reader_b_key_repaired",
        "pixel_audit_verdict", "pixel_audit_note",
    ]
    rev_out = []
    for r in rev_in:
        k = r["key"]
        sid = all_sids[k]
        sbr = sb[k]
        er = esa.get(sid, {})
        evr = ev.get(sid, {})
        ftr = ft.get(sid, {})
        plx, plxe = num(er.get("parallax")), num(er.get("parallax_error"))
        gmag = num(er.get("phot_g_mean_mag"))
        dist_pc = (1000.0 / plx) if (plx and plxe and plx > 0 and plx / plxe >= 5.0) else None
        abs_g = (gmag - 5.0 * math.log10(dist_pc) + 5.0) if (dist_pc is not None and gmag is not None) else None
        sq_date = "2026-12-16" if sbr["batch"] == "core_1535" else sim_396_date
        pformat = "2panel" if r["review_subset"] == "ta_extra" else "3panel"
        pav, pan = pa_map.get(k, ("", ""))
        gd_err = num(ftr.get("g_depth_error")) if num(ftr.get("g_depth_error")) is not None else num(evr.get("g_event_depth_error"))
        td_pair = t_deep_by_sid.get(sid)
        rev_out.append((
            int(sid),
            [
                sid, pub_subset(r["review_subset"]), pformat, r["in_shortlist"], r["in_original_311"],
                r["shortlist_category"], pub_cons(r["consensus"]), r["novelty_status"], r["either_mentions_eclipse"],
                r["candidate_class"], r["event_sign"],
                fmt(num(er.get("ra")), 7), fmt(num(er.get("dec")), 7), fmt(num(er.get("ref_epoch")), 2),
                fmt(num(er.get("pmra")), 3), fmt(num(er.get("pmdec")), 3),
                fmt(plx, 4), fmt(plxe, 4), fmt(num(er.get("ruwe")), 3),
                fmt(gmag, 4), fmt(num(er.get("bp_rp")), 4), fmt(abs_g, 3), fmt(dist_pc, 1),
                fmt(num(ftr.get("g_depth")), 5), fmt(gd_err, 5), fmt(maxsig_by_sid.get(sid), 2), fmt(num(ftr.get("duration_min_d")), 3),
                fmt(num(evr.get("t_first_marked")), 4), fmt(num(evr.get("t_last_marked")), 4), fmt(td_pair[1] if td_pair else None, 4),
                str(evr.get("n_marked") if evr.get("n_marked") is not None else ""),
                str(evr.get("n_episodes") if evr.get("n_episodes") is not None else ""),
                str(evr.get("n_distinct_scans") if evr.get("n_distinct_scans") is not None else ""),
                t1a.get(sid, "NOT_TESTABLE"), tres[sid].get(2, ""), tres[sid].get(3, ""), tres[sid].get(4, ""), t4_unres_all.get(sid, ""),
                r["gaia_and_vsx_flags"], r["dr4_special_tables"], r["triage_flags"], also_rep_by_sid.get(sid, ""),
                sbr["batch"], sq_date, sbr["simbad_n"], (sbr["simbad_types"] or "").strip(), (sbr["max_nbref"] or "").strip(),
                r["pubsweep_20261216_n"], r["pubsweep_20261216_refs"], r["in_gaia_table_mirror"],
                r["neon_verdict"], sub_internal_keys(r["neon_feature"], k, "neon_feature"), sub_internal_keys(r["neon_reason"], k, "neon_reason"),
                "gemini-4-neon-xhigh" if r["neon_verdict"] != "none" else "",
                "2026-12-16" if r["neon_verdict"] != "none" else "",
                r["opus_verdict"], sub_internal_keys(r["opus_feature"], k, "opus_feature"), sub_internal_keys(r["opus_reason"], k, "opus_reason"),
                "claude-opus-5-5-xhigh", r["opus_mode"], "2026-12-16", r["opus_key_repaired"],
                pav, sub_internal_keys(pan, k, "pixel_audit_note") if pan else "",
            ],
        ))
    rev_out.sort(key=lambda x: x[0])
    with (pub / "16_two_family_review_1914_v1.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(cols_1914)
        for _, row in rev_out:
            w.writerow(row)
    print(f"RES_STEP4B_REVIEW_1914_OK rows={len(rev_out)} inline_key_subs={inline_sub_count} ocr_scoped_hits={ocr_scoped_hits} t13_bin_pos_ctrl={t13_bin_pos_ctrl}")
    if ocr_scoped_hits != 2:
        raise SystemExit(f"STOP unexpected ocr_scoped_hits={ocr_scoped_hits} (expected 2: T29191 in both Table 16 and Table 17)")

    # 5. Substitute Gaia source_ids into HIGHLIGHTS.md (FOLLOW_UP.html omitted by owner decision)
    hl_tpl = (in_dir / "HIGHLIGHTS_template.md").read_text(encoding="utf-8")
    replaced = 0
    def repl(m):
        nonlocal replaced
        tk = m.group(1)
        if tk not in t2s:
            raise SystemExit(f"STOP unknown T-key in HIGHLIGHTS_template.md: {tk}")
        replaced += 1
        return t2s[tk]
    hl_out = re.sub(r"\{\{GAIA_ID:(T\d{5})\}\}", repl, hl_tpl).replace("\u2014", "-").replace("\u2013", "-")
    if replaced != exp_hl_placeholders:
        raise SystemExit(f"STOP HIGHLIGHTS replacements {replaced} != {exp_hl_placeholders}")
    if "{{" in hl_out or "}}" in hl_out:
        raise SystemExit("STOP leftover placeholder braces in HIGHLIGHTS.md")
    leftover_t = sorted(set(re.findall(r"\bT\d{5}\b", hl_out)))
    if leftover_t:
        raise SystemExit(f"STOP leftover T-keys in HIGHLIGHTS.md: {leftover_t[:10]}")
    hl_path = out_dir / "HIGHLIGHTS.md"
    hl_path.write_text(hl_out, encoding="utf-8", newline="\n")
    print(f"RES_STEP5_HIGHLIGHTS_OK replacements={replaced} bytes={len(hl_out.encode('utf-8'))}")

    # 5b. Build docs/OVERLAPS_1931_20261216.csv (all matched stars among 1,931 = 1,914 reviewed + 17 unrendered core)
    rev_by_k = {r["key"]: r for r in rev_in}
    k1931_by_k = {r["key"]: r for r in k1931_rows}
    desc_en = {r["label"]: r for r in csv.DictReader((in_dir / "src_desc_en.csv").open(encoding="utf-8", newline=""))}
    tag2l = {}
    for r in csv.DictReader((in_dir / "urls_p23_labels.tsv").open(encoding="utf-8", newline=""), delimiter="\t"):
        m = re.search(r"\[([A-Z]+V?\d+)\]", r["original"])
        if m:
            tag2l[r["new"][:2] + ":" + m.group(1)] = r["new"]
    RPASS = {"out_p1.md": "p1", "out_p2b.md": "p2", "out_p3.md": "p3"}
    raw_labs = collections.defaultdict(set)
    for fn in ("pub_keys_1931_p1.csv", "pub_keys_1931_p23.csv"):
        for r in csv.DictReader((in_dir / fn).open(encoding="utf-8", newline="")):
            for x in r["named_in"].split(";"):
                if x and not x.endswith(":report"):
                    raw_labs[r["key"]].add(x)
    for r in csv.DictReader((in_dir / "ctx_1931.csv").open(encoding="utf-8", newline="")):
        m = re.match(r"- \*\*\[?([A-Z]+V?\d+)\]?", r["text"])
        tag = m.group(1) if m else r["tags"].split(";")[0].replace("prev:", "")
        lab = RPASS[r["report"]] + ":" + tag
        raw_labs[r["key"]].add(tag2l.get(lab, lab))
    pub_labs = {k: sorted(s - {"p1:O01"}) for k, s in raw_labs.items() if s - {"p1:O01"}}
    mirror_keys = {k for k, s in raw_labs.items() if "p1:O01" in s}

    n609_keys = {r["key"] for r in csv.DictReader((in_dir / "n609.csv").open(encoding="utf-8", newline=""))}
    ov_path = out_dir / "OVERLAPS_1931_20261216.csv"
    ov_rows = []
    ov_stats = collections.Counter()
    for k in all_1931_keys:
        sid = all_sids[k]
        km = k1931_by_k[k]
        rr = rev_by_k.get(k)
        kn = rr["gaia_and_vsx_flags"] if rr else (rs_map.get(k, {}).get("known") or "").strip()
        sbr = sb[k]
        sn = int(sbr["simbad_n"] or 0)
        st = (sbr["simbad_types"] or "").strip()
        sot = (sbr.get("simbad_other_types") or "").strip()
        snb = (sbr["max_nbref"] or "").strip()
        t01_ar = also_rep_by_sid.get(sid, "")
        labs = pub_labs.get(k, [])
        in_mir = 1 if k in mirror_keys else 0
        if kn: ov_stats["gaia_vsx"] += 1
        if sn > 0: ov_stats["simbad"] += 1
        if t01_ar: ov_stats["table01_also_reported"] += 1
        if labs: ov_stats["pubsweep_20261216"] += 1
        if in_mir: ov_stats["gaia_table_mirror"] += 1
        if not (kn or sn > 0 or t01_ar or labs):
            continue
        if sid in short_sids:
            raise SystemExit(f"STOP shortlist star appeared in OVERLAPS: {k}")
        refs, titles, seen_t = [], [], set()
        for l in labs:
            info = desc_en[l]
            ref = info["ref"] or info["github_url"]
            if ref and ref not in refs:
                refs.append(ref)
            td = f"{info['title']} ({info['date']})"
            if td not in seen_t:
                seen_t.add(td)
                titles.append(td)
        cc = str(tiers_by_id[sid].get("candidate_class") or "").strip()
        _ov_sub = pub_subset(km["src_group"])
        if _ov_sub not in ("core_1518", "extended_380", "tier_a_supplement_16", "core_unrendered"):
            raise SystemExit(f"STOP unexpected OVERLAPS review_subset: {_ov_sub!r}")
        ov_rows.append((
            int(sid),
            [
                sid, km["in_core"], km["in_master"], 1 if k in n609_keys else 0,
                _ov_sub, cc, kn,
                sbr["batch"], sn, st, sot, snb,
                t01_ar, "; ".join(refs), "; ".join(titles), in_mir, "2026-12-16",
            ],
        ))
    ov_rows.sort(key=lambda x: x[0])
    with ov_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow([
            "source_id", "in_core_1535", "in_review_1914", "in_609",
            "review_subset", "candidate_class", "gaia_and_vsx_flags",
            "simbad_query_batch", "simbad_matches_2arcsec", "simbad_types", "simbad_other_types", "simbad_max_nbref",
            "table01_also_reported_in", "pubsweep_20261216_refs", "pubsweep_20261216_titles",
            "in_gaia_table_mirror", "sweep_date",
        ])
        for _, row in ov_rows:
            w.writerow(row)
    print(f"RES_STEP5B_OVERLAPS_OK rows={len(ov_rows)} stats={json.dumps(dict(ov_stats), sort_keys=True)}")

    # 6. Copy README.md and build lean documents_v1.zip
    shutil.copyfile(in_dir / "README.md", pub / "README.md")
    zip_members = [
        ("docs/METHODS.md", in_dir / "METHODS.md"),
        ("docs/HIGHLIGHTS.md", hl_path),
        ("docs/OVERLAPS_1931_20261216.csv", ov_path),
        ("docs/COLUMNS.md", in_dir / "COLUMNS.md"),
        ("docs/COLUMNS_ADDENDUM.md", in_dir / "COLUMNS_ADDENDUM.md"),
        ("docs/GLOSSARY.md", in_dir / "GLOSSARY.md"),
        ("prompts/neon.txt", in_dir / "prompts/neon.txt"),
        ("rule_comparison.json", in_dir / "rule_comparison.json"),
    ]
    storage_re = re.compile(rb"gs://" + re.escape(os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket").encode("ascii")) + rb"/[^\s`)]*")
    with zipfile.ZipFile(pub / "documents_v1.zip", "x", zipfile.ZIP_DEFLATED) as zf:
        for arcname, spath in zip_members:
            data = storage_re.sub(b"[private storage]", spath.read_bytes())
            zi = zipfile.ZipInfo(arcname, (2026, 12, 17, 0, 0, 0))
            zf.writestr(zi, data, zipfile.ZIP_DEFLATED)
    print(f"RES_STEP6_ZIP_OK members={len(zip_members)} bytes={(pub / 'documents_v1.zip').stat().st_size}")

    # 6b. Include required audited Detector v2.1 frozen weights bundle
    if not pkl_path.is_file():
        raise SystemExit(f"STOP missing pkl file: {pkl_path}")
    got_pkl_sha = sha256_file(pkl_path)
    if got_pkl_sha != pkl_want_sha:
        raise SystemExit(f"STOP pkl SHA mismatch: {got_pkl_sha} != {pkl_want_sha}")
    shutil.copyfile(pkl_path, pub / pkl_path.name)
    expected_n_files = 10
    print(f"RES_STEP6B_PKL_OK file={pkl_path.name} bytes={(pub / pkl_path.name).stat().st_size} sha256={got_pkl_sha}")

    # 6c. Verify pixel-audit shortlist and cascade-417 tallies BEFORE writing SHA256SUMS (r883 L-2)
    pa_short_c = dict(collections.Counter(r[3][66] for r in short_out if r[3][66]))
    pa_rev_c = dict(collections.Counter(r[1][62] for r in rev_out if r[1][62]))
    c417_pa = collections.Counter(
        pa_map[r["key"]][0] for r in rev_in
        if r["key"] in pa_map
        and r["novelty_status"] != "matched_known_or_published"
        and r["consensus"] == "both_worth"
        and "D4_NEIGHBOUR_TEST_FAILED" not in (r.get("triage_flags") or "")
        and "HINT_artefact-suspected" not in (r.get("triage_flags") or "")
    )
    if pa_short_c != {"CLEAN": 17, "CAVEAT": 101, "ARTEFACT": 6}:
        raise SystemExit(f"STOP shortlist pixel_audit mismatch: {pa_short_c}")
    if dict(c417_pa) != {"CLEAN": 24, "CAVEAT": 149, "ARTEFACT": 7}:
        raise SystemExit(f"STOP cascade417 pixel_audit mismatch: {dict(c417_pa)}")

    # 7. Write SHA256SUMS
    names = sorted(p.name for p in pub.iterdir() if p.is_file())
    if len(names) != expected_n_files:
        raise SystemExit(f"STOP expected {expected_n_files} public files before SHA256SUMS, got {len(names)}: {names}")
    sums_lines = [f"{sha256_file(pub / n)}  {n}\n" for n in names]
    (pub / "SHA256SUMS").write_bytes("".join(sums_lines).encode("ascii"))
    sums_sha = sha256_file(pub / "SHA256SUMS")

    summary = {
        "package_id": "v1.0.0-stage1-pk1896c",
        "file_count_excl_sums": len(names),
        "sha256sums_digest": sums_sha,
        "files": {n: {"bytes": (pub / n).stat().st_size, "sha256": sha256_file(pub / n)} for n in names},
        "shortlist_filename": short_fname,
        "shortlist_rows": len(short_out),
        "shortlist_dr4_special_counts": dict(special_counter),
        "shortlist_known_leaks": {"binary": bin_hits, "vsx": vsx_hits, "also_reported": ar_hits},
        "review_1914_rows": len(rev_out),
        "inline_key_substitutions": inline_sub_count,
        "overlaps_1931_rows": len(ov_rows),
        "overlaps_1931_stats": dict(ov_stats),
        "highlights_gaia_id_replacements": replaced,
        "table01_class_parity_checked_rows": t01_rows,
        "classes_46337": dict(cls_counts),
        "signs_46337": dict(sign_counts),
        "shortlist_categories": dict(collections.Counter(r[3][1] for r in short_out)),
        "shortlist_consensus": dict(collections.Counter(r[3][2] for r in short_out)),
        "shortlist_test_tally": {t: dict(c) for t, c in short_test_tally.items()},
        "shortlist_atlas": dict(collections.Counter(r[3][51] for r in short_out)),
        "table15_followup_decision_counts": dict(sorted(fd_counts.items())),
        "table15_g_bin_counts": dict(sorted(gbin_counts.items())),
        "table15_test4_bin_calibrated_counts": dict(sorted(t4cal_counts.items())),
        "table15_tier_a_test4_cal_split": dict(sorted(ta_t4cal_counts.items())),
        "table15_flags_sum": dict(t15_flags_sum),
        "table15_stage3_remove_in_core": t15_stage3_rem_core,
        "table15_bucket_excluded": fb_counts["excluded_triage_step1"],
        "table15_bucket_read_set": 46337 - fb_counts["excluded_triage_step1"],
        "pixel_audit_total": dict(pa_counts),
        "pixel_audit_shortlist": pa_short_c,
        "pixel_audit_cascade417": dict(c417_pa),
        "pixel_audit_review1914": pa_rev_c,
        "generic_400_check": {"n": len(gen_keys), "nov_present": gen_nov_present, "t13_bin_hits": gen_t13_bin, "vsx_hits": gen_vsx_hits, "known_eb_flags": gen_known_eb},
        "ocr_scoped_inline_fixes": ocr_scoped_hits,
        "overlaps_review_subsets": dict(collections.Counter(r[1][4] for r in ov_rows)),
        "pkl_included": pkl_path.name if pkl_path is not None else "",
    }
    (checks / "pk1896_summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"RES_PK1896_DONE files={len(names)} sums_sha={sums_sha}")


if __name__ == "__main__":
    main()
