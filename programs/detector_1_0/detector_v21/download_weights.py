"""Download and SHA-256-verify the frozen Detector v2.1 ensemble bundle (~603 MB).

Note: The bundle uses Python pickle (scikit-learn 1.6.1 + PyTorch 2.7.1 CPU). Always verify
the SHA-256 checksum before loading, and install requirements-detector.txt in a dedicated venv.
"""
import argparse, hashlib, pathlib, sys, urllib.request

FILENAME = "v2_dr4_frozen_bundle_calibrated.pkl"
EXPECTED_BYTES = 603055585
EXPECTED_SHA256 = "343eca82e8bd58ab08d1c0dd9837d43d558429227bb41a3cf0e24bd33a446ff2"
SOURCES = {
    "zenodo": "https://zenodo.org/records/25384688/files/" + FILENAME + "?download=1",
    "github": "https://github.com/fabian-juenemann/gaia-dr4-dip-candidates/releases/download/v1.0.0/" + FILENAME,
}


def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=sorted(SOURCES), default="zenodo")
    ap.add_argument("--out", type=pathlib.Path, default=pathlib.Path("weights") / FILENAME)
    args = ap.parse_args()
    if EXPECTED_SHA256.startswith("PENDING_"):
        print("SHA-256 is not finalized yet; aborting.", file=sys.stderr)
        return 2
    args.out.parent.mkdir(parents=True, exist_ok=True)
    if args.out.exists():
        got = sha256_file(args.out)
        if got == EXPECTED_SHA256:
            print(f"Already present and verified: {args.out} ({got})")
            return 0
        raise SystemExit(f"Existing file checksum mismatch: {got} != {EXPECTED_SHA256}")
    url = SOURCES[args.source]
    print(f"Downloading {url} -> {args.out} ...")
    tmp = args.out.with_suffix(".tmp")
    h = hashlib.sha256()
    got_bytes = 0
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "gaia-dr4-dip-candidates/1.0.0"})
        with urllib.request.urlopen(req, timeout=120) as resp, tmp.open("wb") as fh:
            for chunk in iter(lambda: resp.read(1 << 20), b""):
                fh.write(chunk)
                h.update(chunk)
                got_bytes += len(chunk)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    got_sha = h.hexdigest()
    if got_bytes != EXPECTED_BYTES or got_sha != EXPECTED_SHA256:
        tmp.unlink(missing_ok=True)
        raise SystemExit(f"Checksum/size mismatch: bytes={got_bytes} sha={got_sha}")
    tmp.replace(args.out)
    print(f"Verified OK: {args.out} ({got_bytes} B, sha256={got_sha})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
