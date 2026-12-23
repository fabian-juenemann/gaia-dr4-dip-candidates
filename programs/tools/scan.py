"""Looks for things that must not be published.   python tools/scan.py [FOLDER] [--words PRIVATE_LIST.txt] | --selftest

Finds long digit strings, e-mail addresses, paths of a computer, storage and network addresses, keys, sky positions, German
words, every character that is not plain ASCII (dashes too, only the small 2 and 3 for square and cube are allowed), unknown file
types and large files. Names of servers, projects and people cannot stand in this public program. Put them into a file of your own,
one per line, and give it with --words.
The folder detector_1_0 holds old files that must stay as they are. They are compared with their checksums instead. To see what the rules
say about them, give that folder: python tools/scan.py detector_1_0
Prints one line per finding without the text itself, only place and kind. The exit code is 0 only without a finding.
"""
import argparse, hashlib, re, sys, tempfile
from pathlib import Path

RULES = {
    "digits": r"(?<![0-9a-f.])\d{12,}(?![0-9a-f])",
    "e-mail": r"[\w.+-]+@[\w-]+\.\w{2,}",
    "path": r"(?<![\w.)}\]])/(?:var|srv|opt|home|tmp|root|etc|mnt|work|Users)\b|\b[A-Za-z]:[\\/](?=\w)|\\Users\\|~/",
    "storage": r"\b(?:gs|s3)://|storage\.googleapis|\b\w+\.iam\.",
    "network": r"(?<![=\d.])\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b|\blocalhost:\d",
    "key": r"-----BEGIN|\bAIza[\w-]{20}|\bsk-[\w-]{16}|\bgh[pousr]_\w{16}|\bya29\.|\bAKIA[0-9A-Z]{12}|(?i:password|api_key|secret|token)\s*[=:]\s*['\"][^'\"]{8}",
    "position": r"(?i)\b(?:ra|dec|glon|glat)(?:_\w+)?['\"]?\s*[=:;,]\s*[+-]?\d{1,3}\.\d{4,}",
    "German": r"(?i)\b(?:und|nicht|eine[nmrs]?|oder|wird|werden|auch|keine?n?|stern|sterne|messung|messungen|zeile|datei|ordner|bitte)\b",
    "not ASCII": r"[^\x00-\x7f\u00b2\u00b3]",
    "web address": r"https?://(?!(?:www\.)?(?:cosmos\.esa\.int|(?:cdn\.)?gea\.esac\.esa\.int|lamost\.org|galah-survey\.org|cloud\.datacentral\.org\.au|asassn-v3\.ifa\.hawaii\.edu|irsa\.ipac\.caltech\.edu|ipac-irsa-ztf\.s3\.amazonaws\.com|nasa-irsa-wise\.s3\.us-west-2\.amazonaws\.com|(?:mast|archive)\.stsci\.edu|doi\.org|arxiv\.org|vizier\.cfa\.harvard\.edu|creativecommons\.org|apache\.org|api\.starglass\.cfa\.harvard\.edu|dasch\.cfa\.harvard\.edu|astrouw\.edu\.pl)\b)",
}
TYPES = {".py", ".txt", ".md", ".csv", ".json", ".jsonl"}
# These three hold German sentences on purpose. German words and umlauts are allowed there, everything else is still looked for.
GERMAN_FILES = {"texts/plain_prompt.txt", "example/texts/plain.jsonl", "example/texts/finds/00001.json"}
UMLAUTS = str.maketrans("", "", "\u00e4\u00f6\u00fc\u00c4\u00d6\u00dc\u00df")
LARGEST = 1_000_000
OLD, OWN = "detector_1_0/", ("README.md", "SHA256SUMS.txt")      # everything else in this folder is unchanged from version 1.0.0
SKIP = {"__pycache__", ".venv", ".git"}      # installed packages and the history are not part of the folder

def scan(folder, words=()):
    """(file, line, kind) of every finding, and the number of files."""
    rules = {k: re.compile(v) for k, v in RULES.items()}
    if words:
        rules["private word"] = re.compile("|".join(map(re.escape, words)), re.I)
    found, files = [], [p for p in sorted(folder.rglob("*")) if p.is_file() and not SKIP & set(p.relative_to(folder).parts)]
    sums = folder / OLD / "SHA256SUMS.txt"
    old = {OLD + x[66:]: x[:64] for x in sums.read_text(encoding="ascii").splitlines()} if sums.is_file() else {}
    found += [(x, 0, "old file is missing") for x in old if not (folder / x).is_file()]
    for p in files:
        name = p.relative_to(folder).as_posix()
        if name.startswith(OLD) and name.removeprefix(OLD) not in OWN:
            if hashlib.sha256(p.read_bytes()).hexdigest() != old.get(name):
                found.append((name, 0, "old file is new or changed"))
            continue
        found += [(name, 0, k + " in the name") for k in ("digits", "private word") if k in rules and rules[k].search(name)]
        if p.suffix not in TYPES and p.name != ".gitignore" or p.stat().st_size > LARGEST:
            found.append((name, 0, "file type or size"))
            continue
        try:
            text = p.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            found.append((name, 0, "not UTF-8"))
            continue
        own = name == "tools/scan.py"      # this file names what it looks for
        german = name in GERMAN_FILES
        for n, line in enumerate(text.splitlines(), 1):
            line = line.translate(UMLAUTS) if german else line
            found += [(name, n, k) for k, r in rules.items() if r.search(line) and not (german and k == "German") and not (own and k not in ("private word", "e-mail", "digits", "not ASCII"))]
    return found, len(files)

def selftest():
    bad = {"digits": "id 123456789" + "0123456", "e-mail": "a.b" + "@example.org", "path": "open('/" + "var/lib/x')", "storage": "g" + "s://name/x", "network": "10.0" + ".0.7",
           "key": "ghp" + "_abcdefghijklmnop1234", "position": "ra_deg: 12" + ".345678", "German": "der Stern " + "wird dunkel", "not ASCII": "2 \u2013 3",
           "web address": "http" + "s://example.org", "private word": "on MyServer-1"}
    good = "flux 0.123456789012345, sha 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08, a/b/c.py, 2026-12-31T09:48:49Z, input/kopf.txt"
    with tempfile.TemporaryDirectory() as t:
        d = Path(t)
        (d / "good.txt").write_text(good, encoding="utf-8")
        assert scan(d, ["myserver"]) == ([], 1), scan(d, ["myserver"])
        for k, text in bad.items():
            (d / "bad.txt").write_text("x\n" + text, encoding="utf-8")
            assert ("bad.txt", 2, k) in scan(d, ["myserver"])[0], k
        (d / "bad.txt").unlink()
        (d / "x.db").write_text("x")
        assert scan(d)[0] == [("x.db", 0, "file type or size")]
        (d / "x.db").unlink(), (d / OLD).mkdir()
        (d / OLD / "a").write_bytes(b"x"), (d / OLD / "SHA256SUMS.txt").write_text(hashlib.sha256(b"x").hexdigest() + "  a\n")
        assert scan(d)[0] == []
        (d / OLD / "a").write_bytes(b"y"), (d / OLD / "b").write_bytes(b"x")
        assert [x[0] for x in scan(d)[0]] == [OLD + "a", OLD + "b"]
    print("SELFTEST OK", len(bad) + 4)

def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("folder", nargs="?", type=Path, default=Path(__file__).resolve().parent.parent)
    a.add_argument("--words", type=Path), a.add_argument("--selftest", action="store_true")
    a = a.parse_args()
    if a.selftest:
        return selftest()
    words = [w for x in a.words.read_text(encoding="utf-8").splitlines() if (w := x.strip())] if a.words else []
    found, n = scan(a.folder, words)
    for f in found:
        print("%s:%d %s" % f)
    print(f"{len(found)} findings in {n} files" + ("" if words else ", without a list of private words"))
    sys.exit(bool(found))

if __name__ == "__main__":
    main()
