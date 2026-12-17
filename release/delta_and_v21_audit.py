"""Delta-sweep 2026-12-17 (public sources -> offline match vs 1,931 stars) + Detector v2.1 .pkl audit.

Runs on a private cloud Spot VM.
- External fetches are strictly public Zenodo/GitHub/arXiv archive URLs (ZERO candidate IDs or coordinates sent).
- Matches extracted 15-20 digit integers strictly offline against keymap_all.csv restricted to keys_1931.csv.
- Also audits v2_dr4_frozen_bundle_calibrated.pkl (SHA-256, pickletools opcodes/globals, raw privacy scan, ID overlap).
- Outputs are strictly keys-only (fail-closed if any 15-20 digit integer appears in exported JSON/CSV).
"""
import collections, concurrent.futures, csv, gzip, hashlib, io, json, os, pathlib, pickletools, re, sys, tarfile, time, urllib.parse, urllib.request, zipfile, zlib

RX = re.compile(rb"(?<![0-9])[0-9]{15,20}(?![0-9])")
RX_STR = re.compile(r"(?<![0-9A-Za-z])[0-9]{15,20}(?![0-9A-Za-z])")
SKIP_EXT = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".svg", ".ico", ".mp4", ".mp3", ".wav", ".woff", ".woff2", ".ttf", ".eot", ".fits", ".fit")
MAX_FILE_B = 80 * 1024 * 1024
UA = "gaia-dr4-v1-delta-sweep/1.0 (public-archive-dedup)"

try:
    import pypdf
except Exception:
    pypdf = None

try:
    import pyarrow.parquet as pq
except Exception:
    pq = None

GH_REPOS = [
    ("arcane99/gaia-dr4-findings", "main", "2026-12-17"),
    ("SSJ2024/gaia-dr4-scatterer-search", "main", "2026-12-17"),
    ("Tusay/bd05-4868-gaia-dr4-transits", "main", "2026-12-17"),
    ("m-kuehne/gaia-dr4-anomaly-search", "main", "2026-12-16"),
    ("DavidAtanoff/gaia-dr4-transit-candidates", "main", "2026-12-16"),
    ("LouisonH/gaia-dr4-eclipsing-giant-4040991173822849664", "main", "2026-12-16"),
    ("lbouldrouis/white-dwarfs-gaia-dr4", "main", "2026-12-16"),
    ("Jimit21/gaia-dr4-cpm-double-stars", "main", "2026-12-16"),
    ("KevinMcK95/gaia-dr4-cstar", "main", "2026-12-16"),
    ("Chrrrrris/compass-dr4", "main", "2026-12-15"),
    ("Belzedar94/gaia-dr4-ucac4-424-054515", "main", "2026-12-15"),
    ("alejandrozarco/gaia-dr4-notes-2026", "main", "2026-12-15"),
    ("rpinho/gaia-dr4-accreted-halo-planets-2026", "main", "2026-12-15"),
    ("rpinho/gaia-dr4-ellipsoidal-ns-2026", "main", "2026-12-15"),
    ("barber5/gaia-dr4-extragalactic-planets", "main", "2026-12-15"),
    ("tadaasatoorian8-ux/gaia-dr4-bh", "main", "2026-12-15"),
    ("karimnhawi/gaia-dr4-sb1-inclinations", "main", "2026-12-15"),
    ("junovhs/coldworlds", "main", "2026-12-15"),
]

ZENODO_IDS = [
    25320279,  # 2026-12-17 TESS eclipses for 123 Gaia DR4 SB1
    25307447,  # 2026-12-16 7 EBs hierarchical triples I
    25307550,  # 2026-12-16 V2874 Cyg
    25296014,  # 2026-12-16 hot subdwarf binaries
    25295652,  # 2026-12-16 Wolf-Rayet candidates
    25302625,  # 2026-12-16 gaia-dr4-cstar
    25244484,  # 2026-12-15 7 EBs hierarchical triples II
    25226268,  # 2026-12-15 23 EBs Gaia DR4 + TESS
    25225868,  # 2026-12-15 6 planet/BD candidates
]


def http_get(url, timeout=45):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def scan_bytes(name, b, want_bytes, depth=0):
    n = name.lower()
    if depth > 4 or len(b) > MAX_FILE_B:
        return set()
    if any(n.endswith(ext) for ext in SKIP_EXT):
        return set()
    if n.endswith(".zip") or b[:4] == b"PK\x03\x04":
        out = set()
        try:
            with zipfile.ZipFile(io.BytesIO(b)) as zf:
                for zi in zf.infolist():
                    if zi.is_dir() or zi.file_size > MAX_FILE_B:
                        continue
                    fn = zi.filename
                    for m in RX.findall(fn.encode("utf-8", "ignore")):
                        if m in want_bytes:
                            out.add(m)
                    if any(fn.lower().endswith(ext) for ext in SKIP_EXT):
                        continue
                    try:
                        out |= scan_bytes(fn, zf.read(zi), want_bytes, depth + 1)
                    except Exception:
                        pass
            return out
        except Exception:
            pass
    if n.endswith((".tar", ".tar.gz", ".tgz")):
        out = set()
        try:
            with tarfile.open(fileobj=io.BytesIO(b)) as tf:
                for m in tf.getmembers():
                    if not m.isfile() or m.size > MAX_FILE_B:
                        continue
                    if any(m.name.lower().endswith(ext) for ext in SKIP_EXT):
                        continue
                    for h in RX.findall(m.name.encode("utf-8", "ignore")):
                        if h in want_bytes:
                            out.add(h)
                    try:
                        fh = tf.extractfile(m)
                        if fh:
                            out |= scan_bytes(m.name, fh.read(), want_bytes, depth + 1)
                    except Exception:
                        pass
            return out
        except Exception:
            pass
    if n.endswith(".gz") or b[:2] == b"\x1f\x8b":
        try:
            dec = gzip.decompress(b)
            if len(dec) <= MAX_FILE_B:
                return scan_bytes(name[:-3], dec, want_bytes, depth + 1)
        except Exception:
            pass
    if n.endswith(".pdf") or b[:5] == b"%PDF-":
        out = set()
        if pypdf:
            try:
                for pg in pypdf.PdfReader(io.BytesIO(b)).pages:
                    tx = pg.extract_text() or ""
                    for h in RX.findall(tx.encode("utf-8", "ignore")):
                        if h in want_bytes:
                            out.add(h)
            except Exception:
                pass
        for sm in re.finditer(rb"stream\r?\n(.*?)endstream", b, re.S):
            try:
                dec = zlib.decompress(sm.group(1))
                for h in RX.findall(dec):
                    if h in want_bytes:
                        out.add(h)
            except Exception:
                pass
        for h in RX.findall(b):
            if h in want_bytes:
                out.add(h)
        return out
    if (n.endswith(".parquet") or b[:4] == b"PAR1") and pq is not None:
        out = set()
        try:
            tbl = pq.read_table(io.BytesIO(b))
            for col in tbl.columns:
                if "int" in str(col.type) or "string" in str(col.type):
                    for v in col.to_pylist():
                        if v is not None:
                            vb = str(v).encode("ascii", "ignore")
                            for h in RX.findall(vb):
                                if h in want_bytes:
                                    out.add(h)
        except Exception:
            pass
        return out
    return {h for h in RX.findall(b) if h in want_bytes}


def audit_pkl(pkl_dir, all_sids_bytes, all_sids_int):
    out = {"files": {}, "pkl_audit": {}}
    for p in sorted(pathlib.Path(pkl_dir).glob("*")):
        if not p.is_file():
            continue
        h = hashlib.sha256()
        with p.open("rb") as f:
            for ch in iter(lambda: f.read(1 << 20), b""):
                h.update(ch)
        out["files"][p.name] = {"bytes": p.stat().st_size, "sha256": h.hexdigest()}
    pkl_p = pathlib.Path(pkl_dir) / "v2_dr4_frozen_bundle_calibrated.pkl"
    if not pkl_p.exists():
        out["pkl_audit"]["error"] = "missing"
        return out
    raw = pkl_p.read_bytes()
    pats = {
        "project_tag": re.compile(re.escape(os.environ.get("GAIA_PROJECT_TAG", "your-gcp-project").encode()), re.I),
        "gs_uri": re.compile(rb"gs://"),
        "win_user": re.compile(rb"(?i)C:\\+Users|/Users/"),
        "codex_box": re.compile(rb"(?i)codex-box"),
        "owner_answer": re.compile(rb"owner_answer"),
        "user_tag": re.compile(rb"(?i)" + re.escape(os.environ.get("GAIA_USER_TAG", "example-user").encode())),
        "surname_tag": re.compile(rb"(?i)" + re.escape(os.environ.get("GAIA_SURNAME_TAG", "example-surname").encode())),
        "email": re.compile(rb"(?<![\w.%+-])[\w.%+-]{1,64}@[A-Za-z0-9.-]{2,64}\.[A-Za-z]{2,12}\b"),
        "secret": re.compile(rb"ya29\.|AIza[0-9A-Za-z_-]{20,}|gh[pousr]_[0-9A-Za-z]{20,}|BEGIN [^\n]*PRIVATE KEY"),
    }
    raw_hits = {}
    for k, rx in pats.items():
        ms = rx.findall(raw)
        if ms:
            raw_hits[k] = len(ms)
    ascii_long = set(RX.findall(raw))
    ascii_sid_hits = len(ascii_long & all_sids_bytes)
    out["pkl_audit"]["raw_privacy_hits"] = raw_hits
    out["pkl_audit"]["ascii_15_20_digit_unique"] = len(ascii_long)
    out["pkl_audit"]["ascii_runlist_sid_hits"] = ascii_sid_hits

    # Safe opcode scan via pickletools.genops (never executes pickle code!)
    globals_seen = collections.Counter()
    recent_strs = []
    suspicious_strs = []
    int_sid_hits = 0
    long_int_count = 0
    binbytes_total = 0
    t0 = time.time()
    n_ops = 0
    truncated = False
    try:
        for op, arg, pos in pickletools.genops(io.BytesIO(raw)):
            n_ops += 1
            if n_ops % 200000 == 0 and (time.time() - t0) > 120:
                truncated = True
                break
            nm = op.name
            if nm == "GLOBAL" and isinstance(arg, str):
                globals_seen[arg] += 1
            elif nm == "STACK_GLOBAL" and len(recent_strs) >= 2:
                globals_seen[f"{recent_strs[-2]}.{recent_strs[-1]}"] += 1
            elif nm in ("BINBYTES", "BINBYTES8", "SHORT_BINBYTES", "BYTEARRAY8") and isinstance(arg, (bytes, bytearray)):
                binbytes_total += len(arg)
            elif nm in ("LONG1", "LONG4", "INT", "LONG") and isinstance(arg, int):
                if 10**14 <= arg < 10**20:
                    long_int_count += 1
                    if arg in all_sids_int:
                        int_sid_hits += 1
            elif nm in ("SHORT_BINUNICODE", "BINUNICODE", "BINUNICODE8", "STRING", "SHORT_BINSTRING") and isinstance(arg, str):
                recent_strs.append(arg)
                if len(recent_strs) > 4:
                    del recent_strs[:-4]
                if len(arg) < 200 and any(w in arg.lower() for w in ("source_id", "gs://", "project_tag", "users\\", "/home/", "/work/", "key", "token", "bundle", "threshold")):
                    if len(suspicious_strs) < 40:
                        suspicious_strs.append(RX_STR.sub("<INT>", arg))
    except Exception as e:
        out["pkl_audit"]["genops_err"] = f"{type(e).__name__}: {str(e)[:120]}"
    out["pkl_audit"]["genops"] = {
        "n_ops": n_ops,
        "seconds": round(time.time() - t0, 2),
        "truncated": truncated,
        "binbytes_total": binbytes_total,
        "long_int_15_20_count": long_int_count,
        "int_runlist_sid_hits": int_sid_hits,
        "globals_top30": globals_seen.most_common(30),
        "interesting_strings_sample": suspicious_strs[:25],
    }
    print(f"RES_PKL_AUDIT ops={n_ops} sec={out['pkl_audit']['genops']['seconds']} raw_hits={raw_hits} ascii_sid={ascii_sid_hits} int_sid={int_sid_hits} trunc={truncated}", flush=True)
    return out


def discover_extra_zenodo(existing_ids):
    extra = []
    # Query Zenodo API for newest Gaia DR4 records (no AND, simple keyword queries)
    for q in ('"Gaia DR4"', '"Gaia DR4" eclipse', '"Gaia DR4" dip', '"Gaia DR4" variable', '"Gaia DR4" transit'):
        try:
            url = "https://zenodo.org/api/records?q=" + urllib.parse.quote(q) + "&size=25&sort=newest"
            z = json.loads(http_get(url, timeout=30).decode("utf-8", "replace"))
            for h in z.get("hits", {}).get("hits", []):
                cr = (h.get("created") or "")[:10]
                rid = int(h.get("id", 0))
                if cr < "2026-12-16" or rid in existing_ids or rid == 25324447:
                    continue
                title = re.sub(r"\s+", " ", (h.get("metadata") or {}).get("title", "")).strip()
                if re.search(r"gaia|dr4", title, re.I) and re.search(r"dip|fad|dim|eclips|transit|varia|occult|epoch|photom|anomal|outburst|flare|blackout|binary|lens|boyajian|star|dwarf|cat|cand", title, re.I):
                    existing_ids.add(rid)
                    extra.append((rid, cr, title[:100]))
        except Exception as e:
            print(f"RES_ZEN_DISC_WARN q={q!r} err={type(e).__name__}", flush=True)
    return extra


def main():
    in_dir, pkl_dir, out_dir = (pathlib.Path(a) for a in sys.argv[1:4])
    out_dir.mkdir(parents=True, exist_ok=True)
    tkr = list(csv.DictReader((in_dir / "keymap_all.csv").open(encoding="utf-8", newline="")))
    kts = [c for c in tkr[0] if all(re.match(r"^T\d+$", r[c] or "") for r in tkr)]
    tcol = kts[0]
    t2s = {r[tcol].strip(): r["source_id"].strip() for r in tkr}
    all_sids_bytes = {s.encode("ascii") for s in t2s.values()}
    all_sids_int = {int(s) for s in t2s.values()}

    k1931 = [r["key"].strip() for r in csv.DictReader((in_dir / "keys_1931.csv").open(encoding="utf-8", newline=""))]
    s2t_1931 = {t2s[k].encode("ascii"): k for k in k1931 if k in t2s}
    want_bytes = set(s2t_1931.keys())
    print(f"RES_INIT want_1931={len(want_bytes)} total_46k={len(all_sids_bytes)} pypdf={bool(pypdf)} pq={bool(pq)}", flush=True)

    rev = {r["key"]: r for r in csv.DictReader((in_dir / "review_1914_keys.csv").open(encoding="utf-8", newline=""))}
    wf = {}
    wfp = in_dir / "walkable_flags_1914_keys.csv"
    if wfp.exists():
        wf = {r["key"]: r for r in csv.DictReader(wfp.open(encoding="utf-8", newline=""))}

    # 1. Audit Detector v2.1 .pkl
    v21_audit = audit_pkl(pkl_dir, all_sids_bytes, all_sids_int)
    (out_dir / "v21_bundle_audit.json").write_text(json.dumps(v21_audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # 2. Discover extra Zenodo records from 2026-12-16..17
    z_set = set(ZENODO_IDS)
    extra_z = discover_extra_zenodo(z_set)
    print(f"RES_ZEN_EXTRA count={len(extra_z)} ids={[x[0] for x in extra_z]}", flush=True)
    all_z = sorted(z_set)

    # 3. Fetch & scan GitHub repos + Zenodo records (parallel + strict wall budget so export ALWAYS runs)
    matches = []  # (key, source_kind, source_id_label, source_date, source_title, source_url, file_or_note)
    source_log = []
    zen_deadline = time.time() + 360.0

    def scan_gh(item):
        repo, branch, pdate = item
        url = f"https://codeload.github.com/{repo}/zip/refs/heads/{branch}"
        t0 = time.time()
        try:
            b = http_get(url, timeout=45)
            hits = {h for h in RX.findall(repo.encode()) if h in want_bytes} | scan_bytes(f"{repo}.zip", b, want_bytes)
            print(f"RES_GH {repo} bytes={len(b)} hits={len(hits)} sec={round(time.time()-t0,1)}", flush=True)
            return hits, {"kind": "github", "id": repo, "date": pdate, "bytes": len(b), "hits": len(hits), "sec": round(time.time()-t0, 1), "ok": True}, item
        except Exception as e:
            print(f"RES_GH_ERR {repo} {type(e).__name__}", flush=True)
            return set(), {"kind": "github", "id": repo, "date": pdate, "ok": False, "err": f"{type(e).__name__}: {str(e)[:80]}"}, item

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for hits, log_entry, (repo, branch, pdate) in ex.map(scan_gh, GH_REPOS):
            for h in sorted(hits):
                matches.append((s2t_1931[h], "github", repo, pdate, repo, f"https://github.com/{repo}", f"zip:{branch}"))
            source_log.append(log_entry)

    def fetch_one_file(fi):
        fn = fi.get("key", "")
        sz = int(fi.get("size", 0))
        if sz > MAX_FILE_B or any(fn.lower().endswith(ext) for ext in SKIP_EXT):
            return fn, None, ("skip", sz)
        if fn.lower().endswith(".pdf") and sz > 10 * 1024 * 1024:
            return fn, None, ("skip_big_pdf", sz)
        furl = (fi.get("links") or {}).get("self")
        if not furl:
            return fn, None, ("no_url", 0)
        try:
            fb = http_get(furl, timeout=25)
            return fn, fb, None
        except Exception as fe:
            return fn, None, (f"err:{type(fe).__name__}", sz)

    def scan_zen(rid):
        if time.time() > zen_deadline:
            print(f"RES_ZEN_SKIP z.{rid} wall_deadline", flush=True)
            return set(), "", "", 0, {"kind": "zenodo", "id": f"doi:10.5281/zenodo.{rid}", "ok": False, "err": "wall_deadline"}, rid
        murl = f"https://zenodo.org/api/records/{rid}"
        t0 = time.time()
        try:
            meta = json.loads(http_get(murl, timeout=25).decode("utf-8", "replace"))
            md = meta.get("metadata") or {}
            title = re.sub(r"\s+", " ", md.get("title", "")).strip()
            cr = (meta.get("created") or "")[:10]
            doi = f"doi:10.5281/zenodo.{rid}"
            hits = {h for h in RX.findall(json.dumps(md).encode("utf-8", "ignore")) if h in want_bytes}
            dl_bytes = 0
            n_files = 0
            skipped_big = []
            files = meta.get("files") or []
            fex = concurrent.futures.ThreadPoolExecutor(max_workers=4)
            try:
                futs = [fex.submit(fetch_one_file, fi) for fi in files]
                try:
                    for fut in concurrent.futures.as_completed(futs, timeout=max(10.0, min(90.0, zen_deadline - time.time()))):
                        try:
                            fn, fb, err = fut.result(timeout=1)
                        except Exception as fe:
                            skipped_big.append(("?", f"err:{type(fe).__name__}"))
                            continue
                        if err is not None:
                            skipped_big.append((fn, err))
                        elif fb is not None:
                            dl_bytes += len(fb)
                            n_files += 1
                            hits |= scan_bytes(fn, fb, want_bytes)
                except concurrent.futures.TimeoutError:
                    skipped_big.append(("record_budget", "timeout"))
            finally:
                fex.shutdown(wait=False, cancel_futures=True)
            print(f"RES_ZEN z.{rid} files={n_files} bytes={dl_bytes} hits={len(hits)} skip={len(skipped_big)} sec={round(time.time()-t0,1)}", flush=True)
            return hits, cr, title, n_files, {"kind": "zenodo", "id": doi, "date": cr, "title": title[:120], "files": n_files, "bytes": dl_bytes, "skipped": len(skipped_big), "hits": len(hits), "sec": round(time.time()-t0, 1), "ok": True}, rid
        except Exception as e:
            print(f"RES_ZEN_ERR z.{rid} {type(e).__name__}", flush=True)
            return set(), "", "", 0, {"kind": "zenodo", "id": f"doi:10.5281/zenodo.{rid}", "ok": False, "err": f"{type(e).__name__}: {str(e)[:80]}"}, rid

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as zex:
        for hits, cr, title, n_files, log_entry, rid in zex.map(scan_zen, all_z):
            doi = f"doi:10.5281/zenodo.{rid}"
            for h in sorted(hits):
                matches.append((s2t_1931[h], "zenodo", doi, cr, title[:140], f"https://doi.org/10.5281/zenodo.{rid}", f"{n_files}f"))
            source_log.append(log_entry)

    # Deduplicate & annotate against review_1914_keys
    seen_pairs = set()
    rows = []
    for k, kind, sid_lbl, sdate, stitle, surl, note in sorted(matches):
        if (k, sid_lbl) in seen_pairs:
            continue
        seen_pairs.add((k, sid_lbl))
        rr = rev.get(k, {})
        wfr = wf.get(k, {})
        rows.append({
            "key": k,
            "kind": kind,
            "source_id_label": RX_STR.sub("<REPO_SID>", sid_lbl),
            "source_date": sdate,
            "source_title": RX_STR.sub("<TITLE_SID>", stitle),
            "novelty_status_pk1895": rr.get("novelty_status", ""),
            "in_shortlist_575": rr.get("in_shortlist", ""),
            "in_410_clean": wfr.get("in_410_clean", ""),
            "is_showcase_50": wfr.get("is_showcase", ""),
            "showcase_index": wfr.get("showcase_index", ""),
            "prev_pub_n": rr.get("pub_n", ""),
        })

    # Write delta_matches.csv
    mp = out_dir / "delta_matches.csv"
    cols = ["key", "kind", "source_id_label", "source_date", "source_title", "novelty_status_pk1895", "in_shortlist_575", "in_410_clean", "is_showcase_50", "showcase_index", "prev_pub_n"]
    with mp.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)

    new_shortlist = sorted({r["key"] for r in rows if r["in_shortlist_575"] == "1"})
    new_410 = sorted({r["key"] for r in rows if r["in_410_clean"] == "1"})
    new_showcase = sorted({(r["showcase_index"], r["key"], r["source_id_label"]) for r in rows if r["is_showcase_50"] == "1"})
    new_unmatched = sorted({r["key"] for r in rows if r["novelty_status_pk1895"] == "unmatched_all_checked"})
    new_1281 = sorted({r["key"] for r in rows if r["novelty_status_pk1895"] in ("unmatched_all_checked", "simbad_star_only", "generic_gaia_tag_only")})

    summary = {
        "sweep_date": "2026-12-17",
        "sources_checked": len(source_log),
        "sources_ok": sum(1 for s in source_log if s.get("ok")),
        "extra_zenodo_discovered": [(x[0], x[1], RX_STR.sub("<SID>", x[2])) for x in extra_z],
        "total_match_pairs": len(rows),
        "unique_keys_matched": len({r["key"] for r in rows}),
        "new_unmatched_all_checked": len(new_unmatched),
        "new_in_1281": len(new_1281),
        "new_in_shortlist_575": len(new_shortlist),
        "new_in_shortlist_keys": new_shortlist,
        "new_in_410_clean": len(new_410),
        "new_in_showcase_50": new_showcase,
        "source_log": [{k: (RX_STR.sub("<SID>", v) if isinstance(v, str) else v) for k, v in s.items()} for s in source_log],
    }
    sp = out_dir / "delta_summary.json"
    sp.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # Fail-closed guard: ZERO 15-20 digit ints in exported files!
    for p in (mp, sp, out_dir / "v21_bundle_audit.json"):
        b = p.read_bytes()
        li = RX.findall(b)
        if li:
            raise SystemExit(f"STOP 15-20 digit int in {p.name}: count={len(li)}")
    # Also exit cleanly via os._exit? No, return 0 so normal flush happens (daemon-less threads finish within 25s socket timeout).
    print(f"RES_DELTA_DONE pairs={len(rows)} uniq={summary['unique_keys_matched']} short575={len(new_shortlist)} clean410={len(new_410)} show50={len(new_showcase)}", flush=True)


if __name__ == "__main__":
    main()
