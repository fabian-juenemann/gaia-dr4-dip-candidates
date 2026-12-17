"""Privacy, wording, and secret scan of every public file in pk1896, also inside documents_v1.zip.

Counts per file and pattern, never prints matched secrets. Any hit in a stop pattern fails (exit 1).
usage: python -I -B relscan.py PUBLIC_DIR OUT_TXT [--expected-pkl-sha SHA256]
"""
import argparse, collections, csv, hashlib, io, os, re, sys, zipfile
from pathlib import Path

csv.field_size_limit(1 << 26)

PROJECT_TAG_SRC = "env" if "GAIA_PROJECT_TAG" in os.environ else "default"
PROJECT_TAG = os.environ.get("GAIA_PROJECT_TAG", "project_tag").encode("ascii")

STOP = {
    "mail address": rb"(?<![\w.%+-])[\w.%+-]{1,64}@[\w.-]{1,253}\.[A-Za-z]{2,63}\b",
    "storage address": rb"gs://",
    "project name": rb"(?i)" + re.escape(PROJECT_TAG),
    "user path": rb"(?i)[\\/](users|home)[\\/]|C:\\\\",
    "work box": rb"(?i)codex-box",
    "private key": rb"-----BEGIN [^\n]{0,40}PRIVATE KEY",
    "google key": rb"ya29\.|AIza[0-9A-Za-z_-]{30}",
    "github key": rb"gh[pousr]_[0-9A-Za-z]{30}",
    "other key": rb"AKIA[0-9A-Z]{16}|xox[baprs]-|sk-[A-Za-z0-9_-]{20}",
    "bearer or password": rb"(?i)bearer [a-z0-9._-]{18}|password\s*[=:]\s*\S{6}|api[_-]?key\s*[=:]\s*\S{12}|client_secret",
    "credential filename": rb"(?i)gcs-worker-key|access_tokens\.db|oauth_creds\.json|google_accounts\.json|d10_address",
    "em dash": rb"\xe2\x80\x94",
    "unfilled place": rb"\{\{|PENDING[_:]",
    "old class name": rb"(?i)\b(gold|silver) (tier|class|list|candidate)|GOLD_|SILVER_",
    "AI verdict of a blind item": rb"mr10_key|blind_key",
    "forbidden human-review sentence": rb"(?i)no human (has )?reviewed the light curves",
}

INTERNAL_TOKEN_RE = re.compile(
    rb"(?<![A-Za-z0-9])(tief\d*|e1p262|ta_extra|single_worth_neon|single_worth_opus)(?![A-Za-z0-9])|p1:O01",
    re.I,
)


def is_new_file(name):
    if re.fullmatch(r"17_exploratory_shortlist_\d+_v1\.csv", name):
        return True
    if re.fullmatch(r"documents_v1\.zip:docs/OVERLAPS_1931_\d{8}\.csv", name):
        return True
    return name in {
        "README.md", "15_runlist_classes_v1.csv", "16_two_family_review_1914_v1.csv",
        "documents_v1.zip:docs/METHODS.md", "documents_v1.zip:docs/HIGHLIGHTS.md",
        "documents_v1.zip:docs/COLUMNS.md", "documents_v1.zip:docs/COLUMNS_ADDENDUM.md",
        "documents_v1.zip:docs/GLOSSARY.md",
    }


TKEY_RE = re.compile(rb"\bT[0-9]{5}\b")
SKEY_RE = re.compile(rb"\bS[0-3][0-9]{2}\b")  # internal story keys S001..S319

REPORT = {
    "MPC": rb"\bMPC\b",
    "VSX": rb"\bVSX\b",
    "withdrawn": rb"(?i)withdrawn",
    "certified or verified": rb"(?i)\b(certified|verified)\b",
    "discovery": rb"(?i)\bdiscover(y|ies|ed)\b",
    "unchecked": rb"(?i)\bunchecked\b",
    "en dash": rb"\xe2\x80\x93",
}

OLD = re.compile(STOP["old class name"].decode())
QUOTED = {
    "01_candidates_v1.csv": {"withdrawn_disposition_conflict_reason"},
    "13_event_transits_v1.csv": {"withdrawn_disposition_conflict_reason"},
    "documents_v1.zip:docs/GLOSSARY.md": set(),
}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("public_dir", type=Path)
    ap.add_argument("out_txt", type=Path)
    ap.add_argument("--expected-pkl-sha", default="")
    ap.add_argument("--skip-weights", action="store_true", help="Allow .pkl listed in SHA256SUMS to be absent on disk.")
    args = ap.parse_args()
    folder, out = args.public_dir, args.out_txt

    lines, bad = [], 0
    lines.append(f"RELSCAN config project_tag_source={PROJECT_TAG_SRC} project_tag_len={len(PROJECT_TAG)} skip_weights={args.skip_weights}")

    def scan(name, data):
        nonlocal bad
        stop = {k: len(re.findall(p, data)) for k, p in STOP.items()}
        if is_new_file(name) or name == "documents_v1.zip:prompts/neon.txt":
            stop["en dash (new file)"] = len(re.findall(rb"\xe2\x80\x93", data))
            stop["internal token (new file)"] = len(INTERNAL_TOKEN_RE.findall(data))
        if is_new_file(name):
            stop["internal T-key (new file)"] = len(TKEY_RE.findall(data))
            stop["internal S-key (new file)"] = len(SKEY_RE.findall(data))
        note = {k: n for k, p in REPORT.items() if (n := len(re.findall(p, data)))}
        hits = {k: n for k, n in stop.items() if n}
        bad += sum(n for k, n in hits.items() if not (k == "old class name" and name in QUOTED))
        lines.append(f"{name} {len(data)} {hashlib.sha256(data).hexdigest()} stop {hits or 0} note {note or 0}")

    for path in sorted(folder.iterdir()):
        if path.is_dir():
            bad += 1
            lines.append(f"UNEXPECTED_DIR {path.name}")
            continue
        if path.suffix == ".pkl":
            # Binary model bundle: verify SHA-256 (audited separately by delta_and_v21_audit.py for keys/IDs/privacy)
            sz = path.stat().st_size
            got = sha256_file(path)
            if not args.expected_pkl_sha:
                bad += 1
                lines.append(f"STOP {path.name} missing --expected-pkl-sha guard")
            elif got != args.expected_pkl_sha:
                bad += 1
                lines.append(f"STOP {path.name} sha256 mismatch got={got} want={args.expected_pkl_sha}")
            else:
                lines.append(f"{path.name} {sz} {got} binary_pkl_sha_verified=OK stop 0 note 0")
            continue
        data = path.read_bytes()
        if path.suffix == ".zip":
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                lines.append(f"{path.name} members {len(archive.namelist())} comment {len(archive.comment)}")
                for item in archive.infolist():
                    scan(path.name + ":" + item.filename, archive.read(item))
            continue
        scan(path.name, data)
        if path.suffix == ".csv":
            text = io.StringIO(data.decode("utf-8"), newline="")
            reader = csv.DictReader(text)
            free, where, shape = {}, collections.Counter(), collections.Counter()
            for row in reader:
                for key, value in row.items():
                    if value and len(value) > 60:
                        free[key] = max(free.get(key, 0), len(value))
                    if value and (m := OLD.search(value)):
                        where[key] += 1
                        shape[re.sub("[0-9]+", "#", value[max(0, m.start() - 40):m.end() + 40])] += 1
            lines.append(f"{path.name} rows {reader.line_num - 1} long text columns {free or 0}")
            if where:
                outside = sum(n for k, n in where.items() if k not in QUOTED.get(path.name, set()))
                bad += outside
                lines.append(f"{path.name} old class name by column {dict(where)}, outside quoted {outside}, samples {shape.most_common(6)}")

    readme_path = folder / "README.md"
    if readme_path.exists():
        rt = readme_path.read_text(encoding="utf-8")
        if "Independent human verification is welcome." not in rt:
            bad += 1
            lines.append("STOP README.md missing required sentence: Independent human verification is welcome.")
        if "\u2014" in rt or "\u2013" in rt:
            bad += 1
            lines.append("STOP README.md contains em or en dash")
    else:
        bad += 1
        lines.append("STOP README.md missing")

    sums_path = folder / "SHA256SUMS"
    if sums_path.exists():
        actual = sorted(p.name for p in folder.iterdir() if p.name != "SHA256SUMS")
        listed = {}
        for ln in sums_path.read_text(encoding="ascii").splitlines():
            h, fn = ln.split("  ", 1)
            listed[fn] = h
        if args.skip_weights:
            expected_present = sorted(fn for fn in listed if not (fn.endswith(".pkl") and fn not in actual))
        else:
            expected_present = sorted(listed)
        if expected_present != actual:
            bad += 1
            lines.append(f"STOP SHA256SUMS mismatch listed={expected_present} actual={actual}")
        else:
            for fn in actual:
                h = sha256_file(folder / fn)
                if h != listed[fn]:
                    bad += 1
                    lines.append(f"STOP SHA256SUMS digest mismatch for {fn}")
        lines.append(f"SHA256SUMS files={len(listed)} digest={sha256_file(sums_path)}")
    else:
        bad += 1
        lines.append("STOP SHA256SUMS missing")

    lines.append(f"RELSCAN stop hits {bad}")
    out.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
