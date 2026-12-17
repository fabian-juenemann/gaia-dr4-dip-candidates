"""Guarded Zenodo uploader for Gaia DR4 dip candidate catalogue v1.0.0 (pk1896).

Standard library only. Defaults to --mode draft (uploads files + metadata to the already-reserved
unpublished draft and verifies MD5/size/metadata; NEVER publishes unless --mode publish is passed
AND ABNAHME + UPLOADGO + Berlin upload hours [06:00, 22:00) + create-only publish_claim.json pass).

usage:
  python -I -B zupload_zenodo.py INPUT_DIR STATE_PREFIX [--mode draft|publish]
                                [--token-source secret|env|dotenv] [--dotenv PATH]

INPUT_DIR holds:
  - public/ (accepted release files including SHA256SUMS)
  - metadata.json (pinned metadata template; may include related_identifiers)
  - creators.json (list of creator dicts, e.g. [{"name": "Juenemann, Fabian"}])
  - go.txt (verbatim owner answer recording ABNAHME and UPLOADGO)
  - order.json with SHA-256 of SHA256SUMS ("sums"), go.txt ("go"), creators.json ("creators"),
    metadata.json ("metadata"), "files" (exact list incl. SHA256SUMS), "base" ("https://zenodo.org"),
    "deposition_id" (int, e.g. 25324447), "expected_doi" ("10.5281/zenodo.25324447"),
    "expected_concept_doi" ("10.5281/zenodo.25324446").
"""
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
from pathlib import Path
from urllib import error, parse, request
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import argparse, hashlib, html, json, os, re, subprocess, sys, time

PROJECT = "--project=" + os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
BUCKET_PREFIX = f"gs://{os.environ.get('GAIA_GCS_BUCKET', 'your-gcs-bucket')}/v1_release/"
SECRET = os.environ.get("GAIA_ZENODO_SECRET", "zenodo-deposit-token")
AGENT = "generic-research-client/1.0"
FIRST_HOUR, LAST_HOUR = 6, 22
UPLOAD_TIMEOUT_S = 1800  # allows streaming ~603 MB .pkl over slower links


class Stop(SystemExit):
    pass


def need(ok, why):
    if not ok:
        raise Stop("ZUP STOP " + why)


def digest(path: Path, kind: str = "sha256") -> str:
    h = hashlib.new(kind)
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _berlin_tz():
    try:
        return ZoneInfo("Europe/Berlin")
    except ZoneInfoNotFoundError:
        # Exact EU CET/CEST fallback for Windows without tzdata package (DST: last Sunday of March/Oct 01:00 UTC).
        utc = datetime.now(timezone.utc)
        def _last_sun(month: int) -> datetime:
            d = datetime(utc.year, month, 31, 1, 0, tzinfo=timezone.utc)
            return d - timedelta(days=(d.weekday() + 1) % 7)
        off = 2 if _last_sun(3) <= utc < _last_sun(10) else 1
        return timezone(timedelta(hours=off))


def berlin():
    now = datetime.now(_berlin_tz())
    need(FIRST_HOUR <= now.hour < LAST_HOUR, f"outside the upload hours, Berlin {now:%H:%M}")
    return now


class NoRedirect(request.HTTPRedirectHandler):
    """A redirect would carry the token to another host."""
    def redirect_request(self, *args):
        return None


class Api:
    def __init__(self, base: str, token: str):
        need(re.fullmatch(r"https://zenodo\.org|http://127\.0\.0\.1:[0-9]+", base), "base address")
        self.base, self.token, self.opener = base, token, request.build_opener(NoRedirect)

    def call(self, method: str, url: str, body=None, size=None, kind="application/json", signed=True, timeout=600):
        need(url.startswith(self.base + "/api/"), "address outside the API")
        head = {"User-Agent": AGENT, "Accept": "application/json"}
        if signed:
            head["Authorization"] = "Bearer " + self.token
        if body is not None:
            head["Content-Type"] = kind
            head["Content-Length"] = str(len(body) if size is None else size)
        try:
            with self.opener.open(request.Request(url, data=body, headers=head, method=method), timeout=timeout) as reply:
                return reply.status, json.loads(reply.read() or b"{}")
        except error.HTTPError as exc:
            return exc.code, {"message": exc.read(400).decode("utf-8", "replace")}


def read_only(api: Api, url: str, good, signed=True):
    for attempt in range(10):
        try:
            code, doc = api.call("GET", url, signed=signed)
        except (OSError, HTTPException, ValueError) as exc:
            code, doc = type(exc).__name__, {}
        if code == 200 and good(doc):
            return doc
        if attempt < 9:
            time.sleep(15)
    raise Stop(f"ZUP STOP not confirmed after publishing ({code}), inspect the Zenodo account first")


def state_write(prefix: str, name: str, doc: dict):
    """Create-only state marker (gs:// or local directory for dry-run tests)."""
    payload = json.dumps(doc, indent=1, sort_keys=True) + "\n"
    if prefix.startswith("gs://"):
        path = Path("/work") / ("zup_" + name) if Path("/work").is_dir() else Path(name)
        path.write_text(payload, encoding="utf-8")
        done = subprocess.run(
            ["gcloud", "storage", "cp", "--if-generation-match=0", str(path), f"{prefix}/{name}", PROJECT, "-q"],
            capture_output=True,
        )
        need(done.returncode == 0, f"state {name} exists or cannot be written: {done.stderr.decode('utf-8', 'replace')[-300:]}")
    else:
        p = Path(prefix) / name
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("x", encoding="utf-8") as fh:
            fh.write(payload)


def abstract(readme: str) -> str:
    part = re.search(r"(?ms)^## Abstract\n(.*?)^## ", readme)
    need(part, "no abstract")
    text = re.sub(r"(?s)<!--.*?-->", "", part[1])
    blocks = [" ".join(b.split()) for b in re.split(r"\n\s*\n", text) if b.strip()]
    need(blocks and not re.search(r"\{\{|PENDING|\u2014|\u2013", text), "unfilled abstract")
    out = []
    for b in blocks:
        esc = html.escape(b, quote=False)
        esc = re.sub(r"`([^`]+)`", r"<code>\1</code>", esc)
        out.append(f"<p>{esc}</p>")
    return "".join(out)


def plain(text: str) -> str:
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", text)).split())


def metadata(folder: Path, day: str) -> dict:
    doc = json.loads((folder / "metadata.json").read_text(encoding="utf-8"))["metadata"]
    creators = json.loads((folder / "creators.json").read_text(encoding="utf-8"))
    need(
        isinstance(creators, list) and creators and all(
            isinstance(c, dict) and c.get("name", "").strip() and set(c) <= {"name", "affiliation", "orcid"}
            for c in creators
        ),
        "creators",
    )
    rel = doc.get("related_identifiers")
    if rel is not None:
        need(
            isinstance(rel, list) and all(
                isinstance(r, dict) and r.get("identifier") and r.get("relation") for r in rel
            ),
            "related_identifiers format",
        )
    doc |= dict(
        creators=creators,
        license="cc-by-nc-4.0",
        access_right="open",
        prereserve_doi=True,
        publication_date=day,
        description=abstract((folder / "public" / "README.md").read_text(encoding="utf-8")),
    )
    need(all(v not in (None, "", []) and "PENDING" not in str(v) for v in doc.values()), "empty metadata")
    return doc


def check_go(text: str, comment_read, creators: list, required_items: tuple[str, ...]):
    blocks = re.split(r"(?m)^\s*(?=(?:ABNAHME|URHEBER|UPLOADGO)\b)", text)
    for item in required_items:
        allowed = ("a", "b") if item == "URHEBER" else ("a",)
        hits = [b for b in blocks if re.match(item + r"\b", b)]
        head = re.fullmatch(item + r" \([^()]*\): Option \((\w+)\) .+", hits[0].splitlines()[0].rstrip()) if len(hits) == 1 else None
        need(head and head[1] in allowed, f"no yes for {item}")
        need("Kommentar" not in hits[0] or comment_read is True, f"unread comment on {item}")
        if item == "URHEBER":
            if head[1] == "b":
                said = set(re.findall(r"[^\s,;:()]+", hits[0].partition("Kommentar")[2]))
                need(all(set(re.findall(r"[^\s,;:()]+", v)) <= said for c in creators for v in c.values()), "creator differs from owner comment")


def same(dep: dict, meta: dict, local: dict, expected_doi: str = ""):
    got = dep["metadata"]
    for key in ("title", "version", "upload_type", "license", "access_right", "publication_date"):
        need(got.get(key) == meta[key], f"stored field {key} differs: {got.get(key)!r} != {meta[key]!r}")
    if "language" in meta:
        need(got.get("language") == meta["language"], f"stored field language differs: {got.get('language')!r} != {meta['language']!r}")
    if expected_doi:
        pr = got.get("prereserve_doi")
        pr_doi = pr.get("doi") if isinstance(pr, dict) else None
        need(pr_doi == expected_doi, f"post-PUT prereserve_doi missing or differs: {pr_doi!r} != {expected_doi!r}")
    keys = ("name", "affiliation", "orcid")
    need([[c.get(k) or None for k in keys] for c in got["creators"]] == [[c.get(k) for k in keys] for c in meta["creators"]], "stored creators differ")
    for key in ("description", "notes"):
        if key in meta:
            need(plain(got.get(key) or "") == plain(meta[key]), f"stored {key} differs")
    need(sorted(got.get("keywords") or []) == sorted(meta.get("keywords") or []), "stored keywords differ")
    want_rel = sorted((r["identifier"], r["relation"]) for r in (meta.get("related_identifiers") or []))
    got_rel = sorted((r.get("identifier"), r.get("relation")) for r in (got.get("related_identifiers") or []))
    need(got_rel == want_rel, f"stored related_identifiers differ: {got_rel} != {want_rel}")
    files = {f["filename"]: (f["checksum"].removeprefix("md5:"), int(f["filesize"])) for f in dep["files"]}
    need(files == local, f"stored files differ: got={sorted(files)} want={sorted(local)}")


def load_token(source: str, base: str, dotenv_path: str) -> str:
    if base != "https://zenodo.org":
        tok = os.environ.pop("ZUP_TEST_TOKEN", "")
    elif source == "secret":
        tok = subprocess.run(
            ["gcloud", "secrets", "versions", "access", "latest", "--secret=" + SECRET, PROJECT],
            stdout=subprocess.PIPE,
            check=True,
        ).stdout.decode().strip()
    elif source == "env":
        tok = os.environ.get("ZENODO_TOKEN", "").strip()
    elif source == "dotenv":
        need(bool(dotenv_path) and Path(dotenv_path).is_file(), "missing --dotenv path")
        tok = ""
        for ln in Path(dotenv_path).read_text(encoding="utf-8").splitlines():
            m = re.match(r"^\s*ZENODO_TOKEN\s*=\s*(.+?)\s*$", ln)
            if m:
                tok = m.group(1).strip().strip('"').strip("'")
                break
    else:
        raise Stop("ZUP STOP invalid token source")
    need(re.fullmatch(r"[!-~]{20,400}", tok), "token format")
    return tok


def preflight_public_links(order: dict, listed: dict, local: dict | None = None) -> None:
    """Before an immutable Zenodo publish, verify companion public URLs return HTTP 200 (unauthenticated)."""
    urls = list(order.get("preflight_urls") or [])
    asset = order.get("preflight_asset")
    pkl_name = "v2_dr4_frozen_bundle_calibrated.pkl"
    if order["base"] == "https://zenodo.org":
        if not urls:
            urls = [
                "https://github.com/fabian-juenemann/gaia-dr4-dip-candidates",
                "https://github.com/fabian-juenemann/when-stars-grow-dark",
                "https://github.com/fabian-juenemann/salt-engine",
                "https://fabian-juenemann.github.io/when-stars-grow-dark/",
            ]
        if pkl_name in listed:
            if not asset:
                asset = {
                    "url": f"https://github.com/fabian-juenemann/gaia-dr4-dip-candidates/releases/download/v1.0.0/{pkl_name}",
                    "sha256": listed[pkl_name],
                    "bytes": local[pkl_name][1] if (local and pkl_name in local) else int(order.get("expected_pkl_bytes", 603055585)),
                }
            if local and pkl_name in local:
                need(int(asset.get("bytes", -1)) == local[pkl_name][1], "preflight_asset bytes differs from local .pkl")
                need(str(asset.get("sha256", "")) == listed[pkl_name], "preflight_asset sha256 differs from SHA256SUMS")
    opener = request.build_opener()
    for url in urls:
        try:
            req = request.Request(url, headers={"User-Agent": AGENT}, method="HEAD")
            with opener.open(req, timeout=30) as resp:
                code = resp.status
        except error.HTTPError as exc:
            code = exc.code
            if code in (405, 501):
                try:
                    req = request.Request(url, headers={"User-Agent": AGENT, "Range": "bytes=0-0"}, method="GET")
                    with opener.open(req, timeout=30) as resp:
                        code = resp.status
                except error.HTTPError as exc2:
                    code = exc2.code
                except (OSError, HTTPException) as exc2:
                    raise Stop(f"ZUP STOP preflight GET {url}: {type(exc2).__name__}")
        except (OSError, HTTPException) as exc:
            raise Stop(f"ZUP STOP preflight HEAD {url}: {type(exc).__name__}")
        need(code in (200, 206), f"preflight URL not public ({code}): {url}")
        print(f"ZUP PREFLIGHT OK {code} {url}", flush=True)
    if asset:
        aurl = asset["url"]
        want_bytes = int(asset["bytes"])
        want_sha = str(asset["sha256"])
        try:
            req = request.Request(aurl, headers={"User-Agent": AGENT}, method="GET")
            h = hashlib.sha256()
            got_bytes = 0
            with opener.open(req, timeout=UPLOAD_TIMEOUT_S) as resp:
                need(resp.status == 200, f"preflight asset HTTP {resp.status}: {aurl}")
                for chunk in iter(lambda: resp.read(1 << 20), b""):
                    h.update(chunk)
                    got_bytes += len(chunk)
        except error.HTTPError as exc:
            raise Stop(f"ZUP STOP preflight asset not public ({exc.code}): {aurl}")
        except (OSError, HTTPException) as exc:
            raise Stop(f"ZUP STOP preflight asset error {aurl}: {type(exc).__name__}")
        got_sha = h.hexdigest()
        need(got_bytes == want_bytes and got_sha == want_sha, f"preflight asset mismatch: bytes={got_bytes}/{want_bytes} sha={got_sha[:16]}/{want_sha[:16]}")
        print(f"ZUP PREFLIGHT ASSET OK {got_bytes} {got_sha[:16]} {aurl}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("input_dir", type=Path)
    ap.add_argument("state_prefix")
    ap.add_argument("--mode", choices=("draft", "publish"), default="draft")
    ap.add_argument("--resume-draft", action="store_true", help="Resume an interrupted draft upload for the same SHA256SUMS (writes create-only resume receipt).")
    ap.add_argument("--token-source", choices=("secret", "env", "dotenv"), default="secret")
    ap.add_argument("--dotenv", default="")
    args = ap.parse_args()

    folder, prefix = args.input_dir, args.state_prefix.rstrip("/")
    order = json.loads((folder / "order.json").read_text(encoding="utf-8"))
    if order["base"] == "https://zenodo.org":
        need(prefix.startswith(BUCKET_PREFIX), f"state folder must be under {BUCKET_PREFIX}")
    public = folder / "public"
    for key, name in (("go", "go.txt"), ("creators", "creators.json"), ("metadata", "metadata.json")):
        need(digest(folder / name) == order[key], f"{name} digest")
    creators = json.loads((folder / "creators.json").read_text(encoding="utf-8"))
    req_items = ("ABNAHME", "UPLOADGO", "URHEBER") if args.mode == "publish" else ("ABNAHME", "URHEBER")
    check_go((folder / "go.txt").read_text(encoding="utf-8"), order.get("comment_read"), creators, req_items)

    files_list = list(order["files"])
    need("SHA256SUMS" in files_list and len(files_list) == len(set(files_list)), "order.files")
    need(digest(public / "SHA256SUMS") == order["sums"], "SHA256SUMS digest differs from order")
    need(sorted(p.name for p in public.iterdir()) == sorted(files_list), "public directory file names differ from order")
    listed = dict(reversed(line.split("  ", 1)) for line in (public / "SHA256SUMS").read_text(encoding="ascii").splitlines())
    need(set(listed) == set(files_list) - {"SHA256SUMS"}, "SHA256SUMS listing")
    for n, h in listed.items():
        need(digest(public / n) == h, f"file digest mismatch for {n}")
    local = {n: (digest(public / n, "md5"), (public / n).stat().st_size) for n in sorted(files_list)}
    meta = metadata(folder, f"{berlin():%Y-%m-%d}")

    token = load_token(args.token_source, order["base"], args.dotenv)
    api = Api(order["base"], token)

    dep_id = int(order["deposition_id"])
    own = f"{api.base}/api/deposit/depositions/{dep_id}"
    code, dep = api.call("GET", own)
    need(code == 200 and dep.get("submitted") is False, f"draft {dep_id} not open: {code} {str(dep.get('message', ''))[:300]}")
    preres = (dep.get("metadata") or {}).get("prereserve_doi")
    preres_doi = preres.get("doi") if isinstance(preres, dict) else ""
    if order.get("expected_doi"):
        need(preres_doi == order["expected_doi"], f"prereserve_doi mismatch: {preres_doi} != {order['expected_doi']}")
    if order.get("expected_concept_doi"):
        got_c = f"10.5281/zenodo.{dep.get('conceptrecid')}" if dep.get("conceptrecid") else ""
        need(got_c == order["expected_concept_doi"], f"concept_doi mismatch: {got_c} != {order['expected_concept_doi']}")
    bucket = dep["links"]["bucket"]

    if args.mode == "draft":
        if args.resume_draft:
            ts = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
            state_write(prefix, f"draft_resume_{order['sums'][:12]}_{ts}.json", dict(order, mode="draft_resume", time=f"{berlin():%Y-%m-%dT%H:%M:%S%z}"))
        else:
            state_write(prefix, f"draft_claim_{order['sums'][:12]}.json", dict(order, mode="draft", time=f"{berlin():%Y-%m-%dT%H:%M:%S%z}"))

    existing = {f["filename"]: (f["checksum"].removeprefix("md5:"), int(f["filesize"])) for f in (dep.get("files") or [])}
    unexpected = set(existing) - set(local)
    need(not unexpected, f"draft already contains unexpected files: {sorted(unexpected)}")

    for name in sorted(files_list):
        if existing.get(name) == local[name]:
            print("ZUP FILE SKIP_MATCH", name, local[name][1], flush=True)
            continue
        for attempt in (1, 2, 3):
            berlin()
            with (public / name).open("rb") as handle:
                try:
                    code, got = api.call(
                        "PUT",
                        f"{bucket}/{parse.quote(name)}",
                        handle,
                        local[name][1],
                        "application/octet-stream",
                        timeout=UPLOAD_TIMEOUT_S,
                    )
                except (OSError, HTTPException, ValueError) as exc:
                    code, got = type(exc).__name__, {}
            if code in (200, 201):
                break
            if attempt < 3:
                time.sleep(10 * attempt)
        need(code in (200, 201), f"file {name} {code} {str(got.get('message', ''))[:300]}")
        need((got["checksum"].removeprefix("md5:"), int(got["size"])) == local[name], f"file {name} stored with different MD5/size")
        print("ZUP FILE", name, local[name][1], flush=True)

    berlin()
    code, dep = api.call("PUT", own, json.dumps({"metadata": meta}).encode("utf-8"))
    need(code == 200, f"metadata {code} {str(dep.get('message', ''))[:300]}")
    code, dep = api.call("GET", own)
    need(code == 200 and dep["submitted"] is False, f"draft {code} {str(dep.get('message', ''))[:300]}")
    same(dep, meta, local, expected_doi=order.get("expected_doi", ""))
    print("ZUP DRAFT COMPLETE", dep_id, flush=True)

    if args.mode == "draft":
        state_write(prefix, f"draft_ok_{args.mode}.json", dict(id=dep_id, sums=order["sums"], files=len(local), submitted=False))
        print("ZUP_DRAFT_ONLY_OK")
        return

    berlin()
    # Run public-link preflight BEFORE writing any create-only publish state so a transient 404/timeout does not block retries (r885 MED-1).
    preflight_public_links(order, listed, local)
    state_write(prefix, f"draft_ok_{args.mode}.json", dict(id=dep_id, sums=order["sums"], files=len(local), submitted=False))
    state_write(prefix, "publish_claim.json", dict(id=dep_id, sums=order["sums"], time=f"{berlin():%Y-%m-%dT%H:%M:%S%z}"))
    try:
        code, reply = api.call("POST", own + "/actions/publish")
    except (OSError, HTTPException, ValueError) as exc:
        code, reply = type(exc).__name__, {}
    print("ZUP PUBLISH ANSWER", code, str(reply.get("message", ""))[:300], flush=True)

    dep = read_only(api, own, lambda doc: doc.get("submitted") is True)
    record, doi = int(dep["record_id"]), dep["doi"]
    if order.get("expected_doi"):
        need(doi == order["expected_doi"], f"published DOI mismatch: {doi} != {order['expected_doi']}")
    seen = read_only(api, f"{api.base}/api/records/{record}", lambda doc: bool(doc.get("files")), signed=False)
    files = {f["key"]: (f["checksum"].removeprefix("md5:"), int(f["size"])) for f in seen["files"]}
    result = dict(
        record=record,
        doi=doi,
        conceptdoi=seen.get("conceptdoi"),
        conceptrecid=seen.get("conceptrecid"),
        files_match=files == local,
        time=f"{datetime.now(_berlin_tz()):%Y-%m-%dT%H:%M:%S%z}",
        sums=order["sums"],
    )
    state_write(prefix, "result.json", result)
    print("ZUP RESULT", json.dumps(result, sort_keys=True), flush=True)
    need(files == local and seen.get("conceptdoi"), "public record differs from accepted files")
    print("ZUP_OK")


if __name__ == "__main__":
    main()
