"""Fail-closed reader for ESA Gaia DR4 auxiliary Chebyshev ASCII ephemerides (ORB2 / INPOP19a).

Official ESA Gaia DR4 auxiliary documentation (opened 2026-12-10):
- https://www.cosmos.esa.int/web/gaia/dr4-spacecraft-ephemeris-orb2-esoc
  ("Data format" / "Gaia spacecraft ephemerides" / "Table 1"):
  "The ephemerides were provided by the European Space Agency Flight Dynamics department.
  The reference system is Barycentric Celestial Reference System (BCRS)."
  "EPHEMERIS_OF=GAIA", "REFERENCE_BODY=SSB", "REFERENCE_EPOCH=2455197.5",
  "TIME_SCALE=TCB", "UNITS=m",
  "GAIA 125142944848221485 474674423506776064 barycentric coordinate time (TCB)".
"""

from __future__ import annotations

import hashlib
import math
from pathlib import Path
import stat
import zipfile

import numpy as np

# technical: runtime path override pointer; cannot change numerical results.
ENV_ORB2_PATH = "GAIA_ORB2_PATH"

# Rule 28: Official ESA Gaia DR4 spacecraft ephemeris (ORB2-file from ESOC) URL and observed
# immutable archive digests (opened 2026-12-10 at https://www.cosmos.esa.int/web/gaia/
# dr4-spacecraft-ephemeris-orb2-esoc, "Quick start"; HTTP Last-Modified: Fri, 20 Nov 2026
# 12:17:17 GMT, Content-Length: 52886623, ETag: "326fc5f-660b439a1c9e0"). Not a science threshold.
ORB2_DOC_URL = "https://www.cosmos.esa.int/web/gaia/dr4-spacecraft-ephemeris-orb2-esoc"
ORB2_DOWNLOAD_URL = (
    "https://anonftp.cosmos.esa.int/pub/GAIA_PUBLIC_DATA/Gaia_DR4/"
    "gaia-dr4-spacecraft-ephemeris-orb2-esoc.zip"
)
ORB2_FILENAME = "gaia-dr4-spacecraft-ephemeris-orb2-esoc.zip"
ORB2_RECEIPT_FILENAME = "gaia-dr4-spacecraft-ephemeris-orb2-esoc.receipt.json"
STAGED_ORB2_OBJECT = f"v1_release/esa_full_staging/auxiliary/{ORB2_FILENAME}"
STAGED_ORB2_RECEIPT_OBJECT = f"v1_release/esa_full_staging/auxiliary/{ORB2_RECEIPT_FILENAME}"
STAGED_ORB2_URI = f"gs://your-gcs-bucket/{STAGED_ORB2_OBJECT}"
STAGED_ORB2_BYTES = 52_886_623
STAGED_ORB2_SHA256 = "a6561d3bf4014e12161184a899207885920a12d3b0c6ca270759b2043416e4c4"
STAGED_ORB2_MD5 = "d43950fdb85c732b8e5c092213dfe2b1"
ORB2_DATA_MEMBER = "gaia-dr4-spacecraft-ephemeris-orb2-esoc/GAIA/Orb2Ephemeris_GAIA_GAIA.data"
ORB2_TEST_DATA_MEMBER = "gaia-dr4-spacecraft-ephemeris-orb2-esoc/test_data/TEST_DATA_Orb2Ephemeris_GAIAPosVel.txt"
INPOP19A_EARTH_MEMBER = "gaia-dr4-solar-system-ephemerides-inpop19a/INPOP/SsoEphemeris_INPOP_STATE_EARTH.data"

# Rule 28: Exact ESA DR4 ASCII header fields ("Data format": REFERENCE_BODY=SSB,
# REFERENCE_EPOCH=2455197.5, TIME_SCALE=TCB, UNITS=m), SI definitions, and IAU 2006 B3
# constants matching cat1/moving_objects.py:100-107.
EXPECTED_META_COMMON = {
    "REFERENCE_BODY": "SSB",
    "REFERENCE_EPOCH": "2455197.5",
    "TIME_SCALE": "TCB",
    "UNITS": "m",
}
NS_PER_DAY = 86_400.0 * 1e9
METERS_PER_KM = 1000.0
GAIA_JD_ZERO, GAIA_MJD_ZERO = 2455197.5, 55197.0
TCB_T0_JD, TCB_LB, TDB0_D = 2443144.5003725, 1.550519768e-8, -6.55e-5 / 86400.0


class Orb2Error(ValueError):
    """ORB2 archive, format, integrity pin, or requested epoch is invalid."""


def _require_regular_file(path: Path, label: str = "ephemeris file") -> Path:
    p = Path(path)
    if not p.exists() and not p.is_symlink():
        raise Orb2Error(f"Missing {label}: {p}")
    info = p.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise Orb2Error(f"{label} must be a regular non-symlink file: {p}")
    return p


def file_digests(path: Path) -> dict[str, object]:
    """Return exact byte size, SHA-256, and MD5 of a regular non-symlink file."""
    p = _require_regular_file(path)
    h256, hmd5, size = hashlib.sha256(), hashlib.md5(), 0
    # technical: 1 MiB streaming chunk for hashing; cannot change digests.
    with p.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h256.update(chunk)
            hmd5.update(chunk)
            size += len(chunk)
    return {"bytes": size, "sha256": h256.hexdigest(), "md5": hmd5.hexdigest()}


def mjd_tdb_to_tcb_ns(mjds_tdb) -> np.ndarray:
    """Convert MJD(TDB) to TCB nanoseconds since JD 2455197.5 (exact IAU 2006 B3 inverse)."""
    arr = np.asarray(mjds_tdb, dtype=np.float64)
    if arr.ndim != 1 or not np.isfinite(arr).all():
        raise Orb2Error("Expected a 1D array of finite TDB MJDs")
    t_tdb = arr - GAIA_MJD_ZERO
    return ((t_tdb - TDB0_D + TCB_LB * (GAIA_JD_ZERO - TCB_T0_JD)) / (1.0 - TCB_LB)) * NS_PER_DAY


def _parse_position_stream(stream, *, expected_body: str) -> tuple[dict[str, str], np.ndarray, np.ndarray]:
    """Parse BEGIN TYPE = POSITION Chebyshev granules fail-closed from a byte stream."""
    in_pos = in_meta = saw_end_meta = saw_end_pos = saw_sentinel = False
    meta: dict[str, str] = {}
    times_list: list[int] = []
    coeffs_by_dim: list[list[list[float]]] = [[], [], []]
    ncoeffs_list: list[int] = []
    exp_g = exp_dim = 0
    g_time: int | None = None
    g_nc: int | None = None

    for lineno, raw in enumerate(stream, 1):
        try:
            line = raw.decode("ascii").strip()
        except UnicodeDecodeError as exc:
            raise Orb2Error(f"Non-ASCII bytes at line {lineno}") from exc
        if not line:
            continue
        if not in_pos:
            in_pos = line == "BEGIN TYPE = POSITION"
            continue
        if line == "END TYPE = POSITION":
            saw_end_pos = True
            break
        if line == "BEGIN METADATA":
            in_meta = True
            continue
        if line == "END METADATA":
            if not in_meta:
                raise Orb2Error(f"Unexpected END METADATA at line {lineno}")
            in_meta, saw_end_meta = False, True
            continue
        if in_meta:
            if "=" not in line:
                raise Orb2Error(f"Malformed metadata at line {lineno}")
            k, v = line.split("=", 1)
            meta[k.strip()] = v.strip()
            continue
        if not saw_end_meta or saw_sentinel:
            raise Orb2Error(f"Unexpected data line {lineno}")
        if line.startswith("Granule"):
            continue

        parts = line.split()
        if len(parts) < 4:
            raise Orb2Error(f"Truncated granule line {lineno}")
        try:
            g, dim, nc, tns = int(parts[0]), int(parts[1]), int(parts[2]), int(parts[3])
        except ValueError as exc:
            raise Orb2Error(f"Invalid integer fields at line {lineno}") from exc
        if g != exp_g or dim != exp_dim or nc < 0 or len(parts) != 4 + nc:
            raise Orb2Error(f"Granule structure mismatch at line {lineno}")
        if dim == 0:
            g_time, g_nc = tns, nc
            times_list.append(tns)
            if nc > 0:
                ncoeffs_list.append(nc)
        elif tns != g_time or nc != g_nc:
            raise Orb2Error(f"Inconsistent time/nCoeffs in granule {g} (line {lineno})")
        if nc > 0:
            try:
                row = [float(x) for x in parts[4:]]
            except ValueError as exc:
                raise Orb2Error(f"Non-numeric coefficient at line {lineno}") from exc
            if not all(math.isfinite(v) for v in row):
                raise Orb2Error(f"Nonfinite coefficient at line {lineno}")
            coeffs_by_dim[dim].append(row)
        exp_dim += 1
        if exp_dim == 3:
            if g_nc == 0:
                saw_sentinel = True
            exp_dim, exp_g = 0, exp_g + 1

    if not (in_pos and saw_end_meta and saw_end_pos and saw_sentinel) or exp_dim != 0:
        raise Orb2Error("Incomplete POSITION section")
    for key, want in {**EXPECTED_META_COMMON, "EPHEMERIS_OF": expected_body}.items():
        if meta.get(key) != want:
            raise Orb2Error(f"Metadata mismatch for {key}: got {meta.get(key)!r}, expected {want!r}")
    n_gran = len(ncoeffs_list)
    times_ns = np.asarray(times_list, dtype=np.int64)
    if n_gran == 0 or len(times_ns) != n_gran + 1 or not np.all(np.diff(times_ns) > 0):
        raise Orb2Error("Empty or non-monotonic granule time grid")
    coeffs = np.zeros((n_gran, 3, max(ncoeffs_list)), dtype=np.float64)
    for dim in range(3):
        for g, row in enumerate(coeffs_by_dim[dim]):
            coeffs[g, dim, : len(row)] = row
    return meta, times_ns, coeffs


class Orb2Ephemeris:
    """Fail-closed Chebyshev evaluator for ESA Gaia DR4 ASCII ephemerides (ORB2 / INPOP19a)."""

    def __init__(
        self,
        path: Path,
        *,
        member: str | None = None,
        expected_body: str = "GAIA",
        expected_sha256: str | None = None,
        verify_pin: bool = False,
    ):
        p = _require_regular_file(Path(path), "ORB2 ephemeris")
        digests = file_digests(p)
        self.path = p.resolve()
        self.bytes, self.sha256, self.md5 = int(digests["bytes"]), str(digests["sha256"]), str(digests["md5"])
        if verify_pin and (self.bytes != STAGED_ORB2_BYTES or self.sha256 != STAGED_ORB2_SHA256):
            raise Orb2Error(
                f"ORB2 {self.path} does not match pinned release "
                f"(got bytes={self.bytes}, sha256={self.sha256}; expected {STAGED_ORB2_BYTES}, {STAGED_ORB2_SHA256})"
            )
        if expected_sha256 is not None and self.sha256 != expected_sha256:
            raise Orb2Error(f"ORB2 {self.path} SHA-256 mismatch: got {self.sha256}, expected {expected_sha256}")

        if zipfile.is_zipfile(self.path):
            target = member or (ORB2_DATA_MEMBER if expected_body == "GAIA" else INPOP19A_EARTH_MEMBER)
            try:
                with zipfile.ZipFile(self.path, "r") as zf:
                    if target not in zf.namelist():
                        raise Orb2Error(f"Archive {self.path} missing member {target!r}")
                    with zf.open(target, "r") as stream:
                        meta, times_ns, coeffs = _parse_position_stream(stream, expected_body=expected_body)
            except zipfile.BadZipFile as exc:
                raise Orb2Error(f"Corrupt zip archive {self.path}: {exc}") from exc
            self.member: str | None = target
        else:
            with self.path.open("rb") as stream:
                meta, times_ns, coeffs = _parse_position_stream(stream, expected_body=expected_body)
            self.member = None
        self.metadata, self.times_ns, self.coeffs = meta, times_ns, coeffs
        self.n_granules = int(coeffs.shape[0])

    @property
    def coverage_tcb_ns(self) -> tuple[int, int]:
        return int(self.times_ns[0]), int(self.times_ns[-1])

    def positions_tcb_ns(self, t_ns) -> np.ndarray:
        """Evaluate BCRS TCB positions (m) at TCB nanoseconds since JD 2455197.5."""
        raw = np.asarray(t_ns)
        if raw.ndim != 1:
            raise Orb2Error("Expected a 1D array of TCB nanosecond epochs")
        if len(raw) == 0:
            return np.empty((0, 3), dtype=np.float64)
        if np.issubdtype(raw.dtype, np.integer):
            ts_int = raw.astype(np.int64, copy=False)
            lo, hi = int(self.times_ns[0]), int(self.times_ns[-1])
            if np.any((ts_int < lo) | (ts_int > hi)):
                raise Orb2Error(f"Requested TCB epoch outside ORB2 coverage [{lo}, {hi}]")
            idx = np.clip(np.searchsorted(self.times_ns, ts_int, side="right") - 1, 0, self.n_granules - 1)
            dt_ns = (ts_int - self.times_ns[idx]).astype(np.float64)
        else:
            ts = raw.astype(np.float64, copy=False)
            if not np.isfinite(ts).all():
                raise Orb2Error("Nonfinite TCB nanosecond epoch requested from ORB2 reader")
            lo_f, hi_f = float(self.times_ns[0]), float(self.times_ns[-1])
            if np.any((ts < lo_f) | (ts > hi_f)):
                raise Orb2Error(f"Requested TCB epoch outside ORB2 coverage [{lo_f:.1f}, {hi_f:.1f}]")
            idx = np.clip(np.searchsorted(self.times_ns, ts, side="right") - 1, 0, self.n_granules - 1)
            dt_ns = ts - self.times_ns[idx].astype(np.float64)
        u = 2.0 * dt_ns / (self.times_ns[idx + 1] - self.times_ns[idx]).astype(np.float64) - 1.0
        b1 = np.zeros((len(raw), 3), dtype=np.float64)
        b2 = np.zeros((len(raw), 3), dtype=np.float64)
        two_u = (2.0 * u)[:, None]
        for k in range(self.coeffs.shape[2] - 1, 0, -1):
            b2, b1 = b1, two_u * b1 - b2 + self.coeffs[idx, :, k]
        pos = u[:, None] * b1 - b2 + self.coeffs[idx, :, 0]
        if not np.isfinite(pos).all():
            raise Orb2Error("Nonfinite ORB2 Chebyshev position evaluation")
        return pos

    def positions_tdb_km(self, mjds_tdb) -> np.ndarray:
        """Evaluate BCRS positions in TDB-compatible km (with IAU 2006 B3 1 - L_B scaling)."""
        return (self.positions_tcb_ns(mjd_tdb_to_tcb_ns(mjds_tdb)) / METERS_PER_KM) * (1.0 - TCB_LB)


def load_orb2_validation_points(zip_path: Path, *, member: str = ORB2_TEST_DATA_MEMBER) -> tuple[np.ndarray, np.ndarray]:
    """Load official ESA TEST_DATA_Orb2Ephemeris_GAIAPosVel.txt (t_ns_tcb, pos_m)."""
    p = _require_regular_file(Path(zip_path), "ORB2 zip")
    times, positions = [], []
    with zipfile.ZipFile(p, "r") as zf:
        if member not in zf.namelist():
            raise Orb2Error(f"Archive {p} missing ESA validation member {member!r}")
        with zf.open(member, "r") as fh:
            for raw in fh:
                s = raw.decode("ascii").strip()
                if not s or not (s[0].isdigit() or s[0] in "+-"):
                    continue
                parts = s.split()
                if len(parts) < 4:
                    raise Orb2Error(f"Malformed validation row in {member}")
                times.append(int(parts[0]))
                positions.append([float(parts[1]), float(parts[2]), float(parts[3])])
    if not times:
        raise Orb2Error(f"No validation points found in {member}")
    return np.asarray(times, dtype=np.int64), np.asarray(positions, dtype=np.float64)
