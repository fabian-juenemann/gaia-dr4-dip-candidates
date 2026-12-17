"""Offline scan of all 1,931 stars (1,914 two-family master + 17 unrendered core) against:
  1. Already-staged pubsweep files (p1/, p23/) + URL strings from urls_p1.tsv / urls_p23.tsv
  2. The 3 sweep markdown reports (out_p1.md, out_p2b.md, out_p3.md)
  3. Gaia DR4 / VSX / also_reported_in tables (tiers, dr4_binary, novelty, candidate_events, 01_candidates_v1.csv)
Zero external network requests. Keys-only outputs (no Gaia source_id, no RA/Dec, fail-closed on 15-20 digit ints).
usage: python -B check_offline_1931.py KEYMAP KEYS_1931 RUN_OUT T01_CSV URLS_P1 DIR_P1 URLS_P23 DIR_P23 OLD_P1 OLD_P23 REP_DIR OUT_DIR
"""
import collections, csv, gzip, io, json, math, os, re, sys, tarfile, zipfile, zlib
from pathlib import Path
import pyarrow.parquet as pq

csv.field_size_limit(1 << 26)
RX = re.compile(rb"(?<![0-9])[0-9]{15,20}(?![0-9])")
RXS = re.compile(r"(?<![0-9.])[0-9]{15,20}(?![0-9])")
TAG = re.compile(r"\[([A-Z]{1,3}\d{1,3})\]|\b([A-Z]{1,2}V?\d{1,3})\.\s")
MAXB = 120 * 1024 * 1024

try:
    import pypdf
except Exception:
    pypdf = None
print("RES pypdf", bool(pypdf), flush=True)


def pdf_ids(b):
    found = set()
    if pypdf:
        try:
            for pg in pypdf.PdfReader(io.BytesIO(b)).pages:
                tx = pg.extract_text() or ""
                found |= set(RX.findall(tx.replace(" ", "").encode()))
                found |= set(RX.findall(tx.encode()))
        except Exception as e:
            print("RES pdf_err", type(e).__name__, flush=True)
    for m in re.finditer(rb"stream\r?\n(.*?)endstream", b, re.S):
        try:
            found |= set(RX.findall(zlib.decompress(m.group(1))))
        except Exception:
            pass
    return found | set(RX.findall(b))


def scan(name, b, depth=0):
    n = name.lower()
    if depth > 4:
        return set()
    if n.endswith(".zip") or b[:4] == b"PK\x03\x04":
        out = set()
        try:
            z = zipfile.ZipFile(io.BytesIO(b))
            for i in z.infolist():
                if i.file_size <= MAXB and not i.is_dir():
                    out |= set(RX.findall(i.filename.encode())) | scan(i.filename, z.read(i), depth + 1)
            return out
        except zipfile.BadZipFile:
            pass
    if n.endswith((".tar", ".tar.gz", ".tgz")):
        try:
            out = set()
            with tarfile.open(fileobj=io.BytesIO(b)) as t:
                for m in t.getmembers():
                    if m.isfile() and m.size <= MAXB:
                        out |= set(RX.findall(m.name.encode())) | scan(m.name, t.extractfile(m).read(), depth + 1)
            return out
        except tarfile.TarError:
            pass
    if n.endswith(".gz") or b[:2] == b"\x1f\x8b":
        try:
            return scan(name[:-3], gzip.decompress(b), depth + 1)
        except OSError:
            pass
    if n.endswith(".pdf") or b[:5] == b"%PDF-":
        return pdf_ids(b)
    if n.endswith(".parquet") or b[:4] == b"PAR1":
        try:
            t = pq.read_table(io.BytesIO(b))
            out = set()
            for col in t.columns:
                for v in col.to_pylist():
                    if v is not None and not isinstance(v, (float, bytes, dict, list)):
                        out |= set(RX.findall(str(v).encode()))
            return out
        except Exception as e:
            print("RES parquet_err", type(e).__name__, flush=True)
    return set(RX.findall(b))


def scan_pass(urls_tsv, dl_dir, s2t_want, tag):
    urows = list(csv.DictReader(open(urls_tsv, encoding="utf-8", newline=""), delimiter="\t"))
    files_by_idx = collections.defaultdict(list)
    for fn in sorted(os.listdir(dl_dir)):
        m = re.match(r"^(\d+)_", fn)
        if m:
            files_by_idx[int(m.group(1))].append(fn)
    named = collections.defaultdict(set)
    n_files = 0
    for i, r in enumerate(urows):
        lab = r["label"].strip()
        url = r["url"].strip()
        ids = {x.decode() for x in RX.findall(url.encode())}
        for fn in files_by_idx.get(i, []):
            p = os.path.join(dl_dir, fn)
            b = open(p, "rb").read()
            if len(b) <= MAXB:
                ids |= {x.decode() for x in scan(fn, b)}
                n_files += 1
        hits = ids & set(s2t_want)
        for s in hits:
            named[s2t_want[s]].add(lab)
    print(f"RES scan_{tag} urls={len(urows)} files_scanned={n_files} matched_keys={len(named)}", flush=True)
    return named


def num(v):
    if v is None or v == "":
        return None
    fv = float(v)
    return None if math.isnan(fv) or math.isinf(fv) else fv


def fmt(v, nd=4):
    return "" if v is None else f"{v:.{nd}f}"


def main():
    km, k1931, run_out, t01, up1, dp1, up23, dp23, old_p1, old_p23, rep_dir, out_dir = sys.argv[1:13]
    os.makedirs(out_dir, exist_ok=True)
    run_out = Path(run_out)

    kmeta = {r["key"]: r for r in csv.DictReader(open(k1931, encoding="utf-8", newline=""))}
    assert len(kmeta) == 1931, len(kmeta)

    tkr = list(csv.DictReader(open(km, encoding="utf-8", newline="")))
    kts = [c for c in tkr[0] if all(re.match(r"^T\d+$", r[c] or "") for r in tkr)]
    assert len(kts) == 1 and "source_id" in tkr[0]
    t2s = {r[kts[0]].strip(): r["source_id"].strip() for r in tkr}
    s2t_want = {}
    for k in kmeta:
        assert k in t2s, f"missing keymap for {k}"
        s2t_want[t2s[k]] = k
    assert len(s2t_want) == 1931

    # 1. Scan staged pubsweep files
    n_p1 = scan_pass(up1, dp1, s2t_want, "p1")
    n_p23 = scan_pass(up23, dp23, s2t_want, "p23")

    # Parity check against old pub_keys.csv
    for tag, old_p, new_m in (("p1", old_p1, n_p1), ("p23", old_p23, n_p23)):
        miss = []
        for r in csv.DictReader(open(old_p, encoding="utf-8", newline="")):
            k = r["key"]
            if k not in kmeta:
                continue
            old_labs = {x for x in r["named_in"].split(";") if x and not x.endswith(":report")}
            new_labs = {x for x in new_m.get(k, set()) if not x.endswith(":report")}
            diff = old_labs - new_labs
            if diff:
                miss.append((k, sorted(diff)))
        print(f"RES parity_{tag} missing_old_labels={len(miss)} sample={miss[:5]}", flush=True)
        if miss:
            # Fail closed if any previously known non-report hit was missed
            sys.exit(5)

    for fn, nm in (("pub_keys_1931_p1.csv", n_p1), ("pub_keys_1931_p23.csv", n_p23)):
        with open(os.path.join(out_dir, fn), "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["key", "src_group", "named_in"])
            for k in sorted(nm):
                w.writerow([k, kmeta[k]["src_group"], ";".join(sorted(nm[k]))])

    # Count NEW hits outside core1535
    new_p1_noncore = [k for k in n_p1 if kmeta[k]["in_core"] == "0" and any(not x.endswith(":report") and x != "p1:O01" for x in n_p1[k])]
    new_p23_noncore = [k for k in n_p23 if kmeta[k]["in_core"] == "0" and any(not x.endswith(":report") for x in n_p23[k])]
    print(f"RES noncore_pub_hits p1={len(new_p1_noncore)} p23={len(new_p23_noncore)}", flush=True)

    # 2. Scan sweep markdown reports (ctx)
    ctx_rows = []
    for rp_name in ("out_p1.md", "out_p2b.md", "out_p3.md"):
        rp = os.path.join(rep_dir, rp_name)
        last = ""
        for ln_no, line in enumerate(open(rp, encoding="utf-8"), 1):
            tags = [a or b for a, b in TAG.findall(line)]
            if tags:
                last = tags[0]
            for sid in set(RXS.findall(line)):
                t = s2t_want.get(sid)
                if t:
                    ctx_rows.append([t, kmeta[t]["src_group"], rp_name, ln_no, ";".join(tags) or ("prev:" + last), RXS.sub("<ID>", line.strip())[:400]])
    with open(os.path.join(out_dir, "ctx_1931.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["key", "src_group", "report", "line", "tags", "text"])
        w.writerows(ctx_rows)
    ctx_noncore = sorted({r[0] for r in ctx_rows if r[1] in ("e1p262", "ta_extra")})
    print(f"RES ctx_1931 rows={len(ctx_rows)} noncore_keys={len(ctx_noncore)} {ctx_noncore}", flush=True)

    # 3. Gaia DR4 / VSX / also_reported_in / basic features for all 1,931 stars
    sid_ints = [int(s) for s in s2t_want]
    def rpq(rel):
        tbl = pq.read_table(run_out / rel, filters=[("source_id", "in", sid_ints)]).to_pylist()
        return {str(r["source_id"]): r for r in tbl}

    tiers = rpq("tiers/tiers.parquet")
    bina = rpq("ai_review/dr4_binary.parquet")
    nov = rpq("novelty/sources.parquet")
    cev = rpq("novelty_dr4/candidate_events.parquet")
    esa = rpq("esa/source.parquet")
    ev = rpq("events/sources.parquet")
    ft = rpq("dip_features/features.parquet")
    mcols = [c for c in next(iter(cev.values())).keys() if c.endswith("_match_count")] if cev else []

    also_rep = {}
    with open(t01, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            s = r["source_id"].strip()
            if s in s2t_want:
                v = (r.get("also_reported_in") or "").strip()
                if v:
                    also_rep[s] = v

    with open(os.path.join(out_dir, "known_1931.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow([
            "key", "src_group", "in_master", "in_core",
            "candidate_class", "event_sign", "phot_g_mean_mag", "bp_rp", "abs_g", "dist_pc",
            "g_depth", "duration_min_d", "n_episodes", "n_distinct_scans",
            "dr4_known_binary_any", "dr4_veb", "vsx_n_matches", "novelty_known_variable",
            "also_reported_in_nonempty", "also_reported_in", "dr4_special_tables",
            "nov_flags", "bina_flags", "any_known_table",
        ])
        any_k_cnt = collections.Counter()
        for k in sorted(kmeta):
            s = t2s[k]
            tr = tiers.get(s, {})
            br = bina.get(s, {})
            nr = nov.get(s, {})
            cr = cev.get(s, {})
            er = esa.get(s, {})
            evr = ev.get(s, {})
            ftr = ft.get(s, {})
            kb = int(bool(br.get("gaia_dr4_known_binary_any")))
            veb = int(bool(br.get("gaia_dr4_veb")))
            vsx = int(num(nr.get("novelty_vsx_n_matches")) or 0)
            nkv = int(bool(nr.get("novelty_known_variable"))) if "novelty_known_variable" in nr else 0
            ar = also_rep.get(s, "")
            # mask any 15-20 digit IDs inside also_reported_in if present
            ar_clean = RXS.sub("<ID>", ar).replace("\n", " ").replace("\r", " ")
            specs = sorted(m[4:-12] if m.startswith("dr4_") else m[:-12] for m in mcols if (num(cr.get(m)) or 0) > 0)
            def true_flags(d):
                fl = []
                for ck, cv in sorted(d.items()):
                    if ck in ("source_id", "ra", "dec") or ck.endswith(("_deg", "_arcsec", "_mag", "_err", "_error", "_id", "_date", "_epoch", "_version", "_period_d", "_d")):
                        continue
                    if isinstance(cv, bool) and cv:
                        fl.append(ck)
                    elif isinstance(cv, (int, float)) and not isinstance(cv, bool) and math.isfinite(cv) and cv > 0:
                        if any(tok in ck for tok in ("match", "known", "binary", "veb", "var", "flag", "is_", "has_", "in_", "count", "yso", "nss", "eb", "sso", "vsx")):
                            fl.append(f"{ck}={int(cv) if float(cv).is_integer() else round(float(cv), 4)}")
                return ";".join(fl)
            nf_s = true_flags(nr)
            bf_s = true_flags(br)
            any_k = int(bool(kb or veb or vsx or nkv or ar or specs or ("known" in nf_s) or ("vsx" in nf_s) or ("var" in nf_s) or ("external" in nf_s) or ("yso" in nf_s) or bf_s))
            any_k_cnt[(kmeta[k]["src_group"], any_k)] += 1
            plx, plxe = num(er.get("parallax")), num(er.get("parallax_error"))
            gmag = num(er.get("phot_g_mean_mag"))
            dist = (1000.0 / plx) if (plx and plxe and plx > 0 and plx / plxe >= 5.0) else None
            ag = (gmag - 5.0 * math.log10(dist) + 5.0) if (dist is not None and gmag is not None) else None
            w.writerow([
                k, kmeta[k]["src_group"], kmeta[k]["in_master"], kmeta[k]["in_core"],
                tr.get("candidate_class", ""), tr.get("event_sign", ""),
                fmt(gmag, 4), fmt(num(er.get("bp_rp")), 4), fmt(ag, 3), fmt(dist, 1),
                fmt(num(ftr.get("g_depth")), 5), fmt(num(ftr.get("duration_min_d")), 3),
                evr.get("n_episodes", ""), evr.get("n_distinct_scans", ""),
                kb, veb, vsx, nkv, int(bool(ar)), ar_clean, ";".join(specs), nf_s, bf_s, any_k,
            ])
    print("RES known_1931 any_k_cnt", json.dumps({f"{a}:{b}": c for (a, b), c in sorted(any_k_cnt.items())}), flush=True)
    # Print novelty column names for audit
    print("RES nov_cols", sorted(next(iter(nov.values())).keys())[:30] if nov else [], flush=True)
    print("RES bina_cols", sorted(next(iter(bina.values())).keys())[:30] if bina else [], flush=True)

    # 4. Strict leak check on all output files
    for fn in sorted(os.listdir(out_dir)):
        txt = open(os.path.join(out_dir, fn), encoding="utf-8").read()
        hits = RXS.findall(txt)
        if hits:
            print(f"RES STOP long int in {fn}: count={len(hits)}")
            sys.exit(6)
    print("RES OFFLINE_1931_DONE", flush=True)


if __name__ == "__main__":
    main()
