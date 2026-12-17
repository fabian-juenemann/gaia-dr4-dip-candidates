"""Merge all 1,914 two-family verdicts + 1,931 SIMBAD + 1,931 offline pubsweep + Gaia DR4/VSX checks.
Applies owner Option (a) (2026-12-16 22:45:37Z, owner_answer_20261216zc_simbad396_opt_a.txt):
  - Keep all 311 original nowhere-known shortlist stars (verified still nowhere-known).
  - Add all other nowhere-known stars among the 1,914 with >= 1 worth_closer_look and NO artefact_or_noise.
  - Add a clear consensus column and produce the full 1,914 two-family review table (keys-only).
Zero Gaia source IDs on disk. Fails closed on missing keys, unknown pubsweep labels, or long ints.
"""
import os
import collections, csv, json, pathlib, re, sys

W = pathlib.Path(os.environ.get("GAIA_WORKSPACE_ROOT", "."))
P93 = W / "09_orchestrator/pk1893"
P95 = W / "09_orchestrator/pk1895"
S396 = P95 / "simbad396/downloaded"
OUT = P95 / "merged"
# OUT.mkdir runs inside main() to avoid side effects on import
H = W / "09_orchestrator/doku3d_1216"
TF = W / "09_orchestrator/tief"
DK = W / "09_orchestrator/doku609"

BAD_CODES = {"KNOWN_VAR", "PULSATOR_TABLE", "REPORTED", "KNOWN_NONPHOT", "KNOWN_EB_UNCHECKED"}
GENERIC_GAIA_FLAGS = frozenset({
    "dr4_vari_rotation_modulation",
    "dr4_vari_classifier_result",
    "dr4_nss_acceleration_astro",
    "dr4_vari_long_period_variable",
    "dr4_vari_short_timescale",
    "historical",
})
MIRROR_LABELS = frozenset({"p1:O01"})
RPASS = {"out_p1.md": "p1", "out_p2b.md": "p2", "out_p3.md": "p3"}
BW = re.compile(r"eclips|binary", re.I)
RX_LONG = re.compile(r"(?<![0-9])[0-9]{15,20}(?![0-9])")


def load_csv(p, delim=","):
    return list(csv.DictReader(p.open(encoding="utf-8", newline=""), delimiter=delim))


def clean_ascii(s):
    if not s:
        return ""
    s = s.replace("\r\n", " ").replace("\r", " ").replace("\n", " ")
    s = s.replace("\u2014", "-").replace("\u2013", "-").replace("\u2212", "-")
    s = s.replace("\u2192", "->").replace("\u2190", "<-")
    s = s.replace("\u00b1", "+-").replace("\u2265", ">=").replace("\u2264", "<=")
    return re.sub(r"\s+", " ", s).strip()


def consensus_label(nv, ov):
    a, b = nv, ov
    if a == "worth_closer_look" and b == "worth_closer_look":
        return "both_worth"
    if (a == "worth_closer_look" and b == "artefact_or_noise") or (b == "worth_closer_look" and a == "artefact_or_noise"):
        return "worth_vs_artefact"
    if a == "worth_closer_look":
        return "single_worth_neon"
    if b == "worth_closer_look":
        return "single_worth_opus"
    if a == "artefact_or_noise" and b in ("artefact_or_noise", "none"):
        return "both_artefact" if b == "artefact_or_noise" else "artefact_vs_other"
    if b == "artefact_or_noise" and a == "none":
        return "artefact_only_opus"
    if "artefact_or_noise" in (a, b):
        return "artefact_vs_other"
    if a == "ordinary_known_type" and b == "ordinary_known_type":
        return "both_ordinary"
    if a == "none" and b == "ordinary_known_type":
        return "ordinary_only_opus"
    if a == "unclear" and b == "unclear":
        return "both_unclear"
    if a == "none" and b == "unclear":
        return "unclear_only_opus"
    if {a, b} == {"ordinary_known_type", "unclear"}:
        return "ordinary_vs_unclear"
    return f"other_{a}_{b}"


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    master = load_csv(P93 / "opus_xhigh_all/out/two_family_master_1914.csv")
    assert len(master) == 1914, len(master)
    # Overlay the 11 blind Neon catch-up readings (2026-12-16 23:09Z) -> 1,914/1,914 both-family coverage
    n11_p = P95 / "neon_11_catchup.jsonl"
    n11 = {}
    if n11_p.exists():
        for ln in n11_p.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                n11[o["key"]] = o
        assert len(n11) == 11, len(n11)
        patched = 0
        for r in master:
            if r["key"] in n11:
                assert r["neon_verdict"] == "none", f"unexpected non-none for {r['key']}"
                r["neon_verdict"] = n11[r["key"]]["verdict"]
                r["neon_feature"] = n11[r["key"]]["feature"]
                r["neon_reason"] = n11[r["key"]]["reason"]
                patched += 1
        assert patched == 11, patched
        print(f"NEON_11_CATCHUP_APPLIED patched={patched}")
    m_by_k = {r["key"]: r for r in master}

    core_keys = {r["key"]: r["group"] for r in load_csv(H / "core_keys.csv")}
    assert len(core_keys) == 1535
    all_1931 = sorted(set(m_by_k) | set(core_keys))
    assert len(all_1931) == 1931

    # Load SIMBAD (1,535 core + 396 extended = 1,931)
    sim = {}
    for r in load_csv(TF / "simbad_tief_0236.csv"):
        sim[r["key"]] = dict(r, batch="core_1535")
    sim396_p = S396 / "simbad_396.csv"
    assert sim396_p.exists(), f"missing {sim396_p}"
    s396_rows = load_csv(sim396_p)
    assert len(s396_rows) == 396, f"simbad_396 rows={len(s396_rows)}"
    for r in s396_rows:
        assert r["key"] not in sim, f"duplicate simbad key {r['key']}"
        sim[r["key"]] = dict(r, batch="extended_396")
    assert set(sim) == set(all_1931), f"sim mismatch {len(sim)} vs 1931"

    # Load offline known_1931.csv
    kn1931 = {r["key"]: r for r in load_csv(S396 / "known_1931.csv")}
    assert len(kn1931) == 1931

    # Load read_set_2006, nowhere.csv, n609, n_rest, neon_round1
    rs = {r["key"]: r for r in load_csv(TF / "read_set_2006.csv")}
    nw311 = {r["key"]: r for r in load_csv(H / "nowhere.csv")}
    assert len(nw311) == 311
    n609 = {r["key"]: r for r in load_csv(DK / "n609.csv")}
    nrest = {r["key"]: r for r in load_csv(DK / "n_rest.csv")}
    nr1 = json.load((DK / "neon_round1.json").open(encoding="utf-8"))
    gnames = {g["id"]: g["name"] for g in nr1["groups"]}
    gassign = nr1["assignment"]

    # Load offline pubsweep for all 1,931 stars (p1, p23, ctx_1931)
    desc_path = P95 / "src_desc_en_1931.csv"
    if not desc_path.exists():
        desc_path = P93 / "src_desc_en.csv"
    desc = {r["label"]: r for r in load_csv(desc_path)}
    tag2l = {}
    for r in load_csv(H / "urls_p23_labels.tsv", delim="\t"):
        m = re.search(r"\[([A-Z]+V?\d+)\]", r["original"])
        if m:
            tag2l[r["new"][:2] + ":" + m.group(1)] = r["new"]

    raw_labs = collections.defaultdict(set)
    for fn in ("pub_keys_1931_p1.csv", "pub_keys_1931_p23.csv"):
        for r in load_csv(S396 / fn):
            for x in r["named_in"].split(";"):
                if x and not x.endswith(":report"):
                    raw_labs[r["key"]].add(x)
    for r in load_csv(S396 / "ctx_1931.csv"):
        m = re.match(r"- \*\*\[?([A-Z]+V?\d+)\]?", r["text"])
        tag = m.group(1) if m else r["tags"].split(";")[0].replace("prev:", "")
        lab = RPASS[r["report"]] + ":" + tag
        raw_labs[r["key"]].add(tag2l.get(lab, lab))

    pub_labs = {}
    mirror_keys = set()
    for k, s in raw_labs.items():
        if s & MIRROR_LABELS:
            mirror_keys.add(k)
        labs = sorted(s - MIRROR_LABELS)
        if labs:
            pub_labs[k] = labs

    missing_desc = sorted({l for ls in pub_labs.values() for l in ls} - set(desc))
    if missing_desc:
        print("MISSING_SRC_DESC_LABELS:", missing_desc)
        # Still report counts of affected non-core keys before stopping
        for l in missing_desc:
            ks = sorted(k for k, ls in pub_labs.items() if l in ls)
            print(f"  {l}: {len(ks)} keys sample={ks[:10]}")
        sys.exit(2)

    # Check old core pubsweep parity (277 core, 83 w609)
    core_pub = len(set(core_keys) & set(pub_labs))
    w609_pub = len(set(n609) & set(pub_labs))
    print(f"PUBSWEEP core={core_pub} w609={w609_pub} all_1931={len(pub_labs)} all_1914={len(set(m_by_k) & set(pub_labs))}")

    # Evaluate every star in 1,931
    sim396_hits = collections.Counter()
    for r in s396_rows:
        if int(r["simbad_n"] or 0) > 0:
            sim396_hits[r["simbad_types"]] += 1
    print(f"SIMBAD_396 matched={sum(sim396_hits.values())}/396 top_types={sim396_hits.most_common(15)}")

    # Print new e1p262 / ta_extra pubsweep & SIMBAD & known_table hits
    noncore_396 = [k for k in all_1931 if k not in core_keys]
    assert len(noncore_396) == 396
    print(f"NONCORE_396 pub_hits={sum(k in pub_labs for k in noncore_396)} mirror_hits={sum(k in mirror_keys for k in noncore_396)}")
    print("  noncore pub hit keys:", [(k, m_by_k[k]["src_group"], pub_labs[k]) for k in noncore_396 if k in pub_labs][:30])
    print("  noncore mirror-only keys:", [k for k in noncore_396 if k in mirror_keys and k not in pub_labs])

    # Check if any 396 star with read_set known=='' has any_known_table==1!
    extra_known = []
    for k in noncore_396:
        rs_kn = (rs.get(k, {}).get("known") or "").strip()
        kr = kn1931[k]
        if not rs_kn and kr["any_known_table"] == "1":
            extra_known.append((k, m_by_k[k]["src_group"], kr["dr4_special_tables"], kr["nov_flags"], kr["bina_flags"], kr["also_reported_in_nonempty"]))
    print(f"NONCORE_396 rs_known_empty BUT any_known_table==1: {len(extra_known)}")
    for x in extra_known[:20]:
        print(" ", x)

    # Check if any 311 star has any_known_table==1!
    nw_extra = []
    for k in sorted(nw311):
        kr = kn1931[k]
        if kr["any_known_table"] == "1" or int(sim[k]["simbad_n"] or 0) > 0 or k in pub_labs or k in mirror_keys:
            nw_extra.append((k, kr["dr4_special_tables"], kr["nov_flags"], kr["bina_flags"], kr["also_reported_in_nonempty"], sim[k]["simbad_n"], pub_labs.get(k), k in mirror_keys))
    print(f"NW311 unexpected known/sim/pub/mirror: {len(nw_extra)} {nw_extra[:10]}")

    # Build strict nowhere-known flag for each of 1,931
    def eval_novelty(k):
        kr = kn1931[k]
        rsr = rs.get(k) or {}
        rs_kn = (rsr.get("known") or "").strip()
        rs_codes = set((rsr.get("codes") or "").split(";"))
        bad_code = bool(rs_codes & BAD_CODES)
        # Note: inspect any_known_table (dr4_binary, veb, vsx, nov_flags, bina_flags, also_reported_in, dr4_special_tables)
        kt = int(kr["any_known_table"])
        sn = int(sim[k]["simbad_n"] or 0)
        st = (sim[k]["simbad_types"] or "").strip()
        labs = pub_labs.get(k, [])
        in_mir = k in mirror_keys
        has_cat_or_pub = bool(rs_kn or bad_code or kt or labs)
        if not has_cat_or_pub and sn == 0 and not in_mir:
            return "unmatched_all_checked", False
        if not has_cat_or_pub and sn > 0 and st in ("*", "PM*") and not in_mir:
            return "simbad_star_only", True
        if not has_cat_or_pub and sn == 0 and in_mir:
            return "mirror_only_no_other", True
        # 4-tier split: separate broad generic automated Gaia DR4 tags (no pub, no typed SIMBAD, no binary/EB/VSX/etc.)
        also = (kr.get("also_reported_in") or "").strip()
        kn_str = rs_kn or (";".join("dr4_" + x for x in kr["dr4_special_tables"].split(";") if x) if kr["dr4_special_tables"] else "")
        flags = {x.strip() for x in kn_str.split(";") if x.strip()}
        if not labs and not also and st in ("", "*", "PM*") and flags and flags.issubset(GENERIC_GAIA_FLAGS) and not in_mir:
            return "generic_gaia_tag_only", True
        return "matched_known_or_published", True

    # Build review_1914 and shortlist
    rev_rows = []
    short_rows = []
    nov_cnt = collections.Counter()
    short_cnt = collections.Counter()
    short_cons = collections.Counter()
    short_src = collections.Counter()
    cons_all = collections.Counter()
    mirror_only_keys = []

    for r in master:
        k = r["key"]
        nv = r["neon_verdict"] or "none"
        ov = r["opus_verdict"]
        assert ov in ("worth_closer_look", "unclear", "ordinary_known_type", "artefact_or_noise")
        cons = consensus_label(nv, ov)
        cons_all[cons] += 1
        nstat, is_matched = eval_novelty(k)
        nov_cnt[(r["src_group"], nstat)] += 1
        if nstat == "mirror_only_no_other":
            mirror_only_keys.append(k)

        in_311 = int(k in nw311)
        if in_311 and nstat != "unmatched_all_checked":
            print(f"WARN 311 star {k} nstat={nstat}")

        # Owner Option (a): keep all 311 + all other unmatched_all_checked with >=1 worth and NO artefact
        if in_311:
            in_short = 1
            if nw311[k]["art"] == "ungewöhnlich":
                cat = "unusual"
                gid = gassign[n609[k]["idx"]]
                gname = gnames[gid]
                basis = "original_311_unusual"
            else:
                cat = "eclipse_like_ordinary"
                gid = "ORD_EB"
                gname = "Ordinary eclipse-like"
                basis = "original_311_eclipse_like"
        elif nstat == "unmatched_all_checked" and ("worth_closer_look" in (nv, ov)) and ("artefact_or_noise" not in (nv, ov)):
            in_short = 1
            cat = "unusual_two_family"
            gid = "TF_NEW"
            gname = "Added by two-model 1,914 review"
            basis = f"option_a_added_{r['src_group']}_{cons}"
        else:
            in_short = 0
            cat = ""
            gid = ""
            gname = ""
            basis = ""

        kr = kn1931[k]
        sr = sim[k]
        rsr = rs.get(k) or {}
        labs = pub_labs.get(k, [])
        refs, titles, seen_t = [], [], set()
        for l in labs:
            info = desc[l]
            rf = info["ref"] or info["github_url"]
            if rf and rf not in refs:
                refs.append(rf)
            td = f"{info['title']} ({info['date']})"
            if td not in seen_t:
                seen_t.add(td)
                titles.append(td)

        # Build concise gaia/vsx flags combining read_set.known and known_1931 special tables if read_set missing
        kn_flags = (rsr.get("known") or "").strip()
        if not kn_flags and kr["dr4_special_tables"]:
            kn_flags = ";".join("dr4_" + x for x in kr["dr4_special_tables"].split(";") if x)

        nf = clean_ascii(r["neon_feature"])
        nr = clean_ascii(r["neon_reason"])
        of = clean_ascii(r["opus_feature"])
        ore = clean_ascii(r["opus_reason"])
        ment_eb = int(bool(BW.search(f"{nf} {nr} {of} {ore}")))

        row_dict = {
            "key": k,
            "review_subset": r["src_group"],
            "review_part": r["part"],
            "in_shortlist": in_short,
            "in_original_311": in_311,
            "shortlist_category": cat,
            "shape_group_id": gid,
            "shape_group_name": gname,
            "inclusion_basis": basis,
            "consensus": cons,
            "novelty_status": nstat,
            "either_mentions_eclipse": ment_eb,
            "neon_mentions_eclipse": int(bool(BW.search(f"{nf} {nr}"))),
            "candidate_class": kr["candidate_class"],
            "event_sign": kr["event_sign"],
            "phot_g_mean_mag": kr["phot_g_mean_mag"],
            "bp_rp": kr["bp_rp"],
            "abs_g": kr["abs_g"],
            "dist_pc": kr["dist_pc"],
            "g_depth": kr["g_depth"],
            "duration_min_d": kr["duration_min_d"],
            "n_episodes": kr["n_episodes"],
            "n_distinct_scans": kr["n_distinct_scans"],
            "gaia_and_vsx_flags": kn_flags,
            "dr4_special_tables": kr["dr4_special_tables"],
            "triage_flags": (rsr.get("codes") or "").strip(),
            "simbad_query_batch": sr["batch"],
            "simbad_matches_2arcsec": sr["simbad_n"],
            "simbad_types": (sr["simbad_types"] or "").strip(),
            "simbad_other_types": (sr.get("simbad_other_types") or "").strip(),
            "simbad_max_nbref": (sr["max_nbref"] or "").strip(),
            "table01_also_reported_in": clean_ascii(kr["also_reported_in"]),
            "pubsweep_20261216_n": len(labs),
            "pubsweep_20261216_labels": ";".join(labs),
            "pubsweep_20261216_refs": "; ".join(refs),
            "pubsweep_20261216_titles": "; ".join(titles),
            "in_gaia_table_mirror": int(k in mirror_keys),
            "neon_verdict": nv,
            "neon_feature": nf,
            "neon_reason": nr,
            "opus_verdict": ov,
            "opus_feature": of,
            "opus_reason": ore,
            "opus_mode": r["opus_mode"],
            "opus_key_repaired": r["opus_repaired"],
        }
        rev_rows.append(row_dict)
        if in_short:
            short_rows.append(row_dict)
            short_cnt[cat] += 1
            short_cons[cons] += 1
            short_src[(in_311, r["src_group"], cons)] += 1

    print(f"\nMIRROR_ONLY_KEYS: {mirror_only_keys}")
    print(f"NOVELTY_COUNTS: {dict(sorted((f'{a}:{b}', c) for (a,b), c in nov_cnt.items()))}")
    print(f"CONSENSUS_ALL_1914: {dict(sorted(cons_all.items()))}")
    print(f"SHORTLIST_TOTAL={len(short_rows)} (orig311={sum(r['in_original_311'] for r in short_rows)}, added={sum(1-r['in_original_311'] for r in short_rows)})")
    print(f"  by_cat: {dict(short_cnt)}")
    print(f"  by_cons: {dict(sorted(short_cons.items()))}")
    print(f"  by_src: {dict(sorted((f'{a}:{b}:{c}', n) for (a,b,c), n in short_src.items()))}")
    print(f"  by_class: {dict(sorted(collections.Counter(r['candidate_class'] for r in short_rows).items()))}")
    print(f"  by_sign: {dict(sorted(collections.Counter(r['event_sign'] for r in short_rows).items()))}")

    # Write review_1914_keys.csv & shortlist_keys.csv
    cols = list(rev_rows[0].keys())
    for fn, data in (("review_1914_keys.csv", rev_rows), ("shortlist_keys.csv", short_rows)):
        p = OUT / fn
        with p.open("w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
            w.writeheader()
            w.writerows(data)
        txt = p.read_text(encoding="utf-8")
        assert not RX_LONG.search(txt), f"long int in {fn}"

    # Write summary JSON
    summ = {
        "total_1914": len(rev_rows),
        "total_1931": len(all_1931),
        "core_1535": len(core_keys),
        "extended_396": len(noncore_396),
        "simbad_396_matched": sum(sim396_hits.values()),
        "simbad_396_types": dict(sim396_hits.most_common()),
        "simbad_1931_matched": sum(int(sim[k]["simbad_n"] or 0) > 0 for k in all_1931),
        "simbad_1914_matched": sum(int(sim[k]["simbad_n"] or 0) > 0 for k in m_by_k),
        "simbad_1914_star_only_all": sum(int(sim[k]["simbad_n"] or 0) > 0 and (sim[k]["simbad_types"] or "").strip() == "*" for k in m_by_k),
        "simbad_1914_star_only_unmatched_elsewhere": sum(r["novelty_status"] == "simbad_star_only" for r in rev_rows),
        "pubsweep_core_1535": core_pub,
        "pubsweep_w609": w609_pub,
        "pubsweep_1931": len(pub_labs),
        "pubsweep_1914": len(set(m_by_k) & set(pub_labs)),
        "pubsweep_396_noncore": sum(k in pub_labs for k in noncore_396),
        "mirror_only_keys": mirror_only_keys,
        "shortlist_total": len(short_rows),
        "shortlist_orig311": sum(r["in_original_311"] for r in short_rows),
        "shortlist_added": sum(1 - r["in_original_311"] for r in short_rows),
        "shortlist_by_category": dict(short_cnt),
        "shortlist_by_consensus": dict(short_cons),
        "shortlist_by_class": dict(collections.Counter(r["candidate_class"] for r in short_rows)),
        "shortlist_by_sign": dict(collections.Counter(r["event_sign"] for r in short_rows)),
        "shortlist_by_src": {f"{a}:{b}:{c}": n for (a, b, c), n in sorted(short_src.items())},
        "shortlist_by_subset": dict(collections.Counter(r["review_subset"] for r in short_rows)),
        "consensus_all_1914": dict(cons_all),
        "novelty_counts_1914": {f"{a}:{b}": c for (a, b), c in sorted(nov_cnt.items())},
        "novelty_totals_1914": dict(collections.Counter(r["novelty_status"] for r in rev_rows)),
    }
    (OUT / "selection_summary.json").write_text(json.dumps(summ, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print("\nWROTE selection_summary.json, review_1914_keys.csv, shortlist_keys.csv")


if __name__ == "__main__":
    main()
