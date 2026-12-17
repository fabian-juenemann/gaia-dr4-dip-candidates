"""Fail-closed ESA SPICE reader for Gaia spacecraft states (H2 geocentric + DE440s Earth)."""

from __future__ import annotations

import hashlib
import math
from pathlib import Path
import re
from typing import Iterable

from astropy import constants, units as u
from astropy.coordinates import get_body_barycentric, get_body_barycentric_posvel, solar_system_ephemeris
from astropy.time import Time
from astropy.utils import iers
import numpy as np

# Rule 28: Pinned package version from requirements-cloud.txt (added 2026-12-08, spicemeas1).
SPICEYPY_PIN = "spiceypy==8.4.0"
# Rule 28: Environment variable for locating a verified local copy of staged GaiaSPICE kernels
# (no external source found, operational test/runtime pointer, checked 2026-12-08; chosen after DR4 staging).
ENV_KERNEL_DIR = "GAIA_SPICE_KERNEL_DIR"
# Rule 28: Environment variable for locating a verified local copy of staged DE440s kernel
# (no external source found, operational test/runtime pointer, checked 2026-12-08; chosen after DE440s staging).
ENV_DE440S_PATH = "GAIA_DE440S_PATH"

# Rule 28: NAIF IDs and frame from gaia_flp_20131219_21250328_v01.bsp comment area
# ("The NAIF ID code for gaia is -123", "relative to Earth in the 'J2000' frame")
# and NAIF Integer ID Codes / Frames Required Reading (0=SSB, 3=EMB, 10=Sun, 399=Earth, J2000=ICRF).
GAIA_NAIF_ID, EARTH_NAIF_ID, EMB_NAIF_ID, SSB_NAIF_ID, SUN_NAIF_ID = -123, 399, 3, 0, 10
SPICE_FRAME = "J2000"
GEOCENTRIC_CHAIN_BODIES = (GAIA_NAIF_ID,)
DEFAULT_CHAIN_BODIES = (GAIA_NAIF_ID, EARTH_NAIF_ID, EMB_NAIF_ID)

# Rule 28: Exact IAU / NAIF time and length definitions (NAIF Time Required Reading:
# J2000 = JD 2451545.0 TDB, MJD = JD - 2400000.5, 1 d = 86400 s; IAU 2012 Res. B2 via astropy).
J2000_JD, J2000_MJD, SECONDS_PER_DAY = 2451545.0, 51544.5, 86400.0
JD_MJD_OFFSET = 2400000.5
AU_KM = float(constants.au.to_value(u.km))
AU_PER_DAY_TO_KM_PER_S = AU_KM / SECONDS_PER_DAY

# Rule 28: SPICE window cell size for spkcov (no external source prescribes a fixed capacity;
# checked 2026-12-08 in NAIF SPK Required Reading; operational buffer capacity >= segment count
# chosen before seeing DR4 gate residuals; zero effect on computed states).
SPK_CELL_CAPACITY = 20000

# Rule 28: Staged ESA Gaia SPICE bucket prefix and receipt path (GaiaSPICE/20261208).
STAGED_PREFIX = "gs://your-gcs-bucket/v1_release/esa_full_staging/GaiaSPICE/20261208"
DEFAULT_RECEIPT_REL = "_receipt/receipt_20261208_complete.tsv"
GAIA_FLP_KERNEL = "spk/gaia_flp_20131219_21250328_v01.bsp"
GEOCENTRIC_KERNELS = (GAIA_FLP_KERNEL,)
DEFAULT_KERNELS = ("lsk/naif0012.tls", "spk/de432s.bsp", GAIA_FLP_KERNEL)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

# Rule 28: Pinned staged bucket copy of NAIF DE440s planetary ephemeris
# (gs://your-gcs-bucket/v1_release/ephemerides/naif/de440s/20261208/de440s.bsp;
# fetched 2026-12-08T20:24:17Z from https://naif.jpl.nasa.gov/pub/naif/generic_kernels/spk/planets/de440s.bsp,
# HTTP Last-Modified: Mon, 21 Dec 2020 19:39:26 GMT, Content-Length: 32726016;
# http_headers.txt, fetched_utc.txt, and de440s.bsp.sha256 staged alongside the kernel).
# Immutable official NAIF kernel size and SHA-256 digest (not a science threshold;
# pinned before running G1-G6 on real data).
STAGED_DE440S_URI = (
    "gs://your-gcs-bucket/v1_release/ephemerides/naif/de440s/20261208/de440s.bsp"
)
STAGED_DE440S_BYTES = 32_726_016
STAGED_DE440S_SHA256 = "c1c7feeab882263fc493a9d5a5b2ddd71b54826cdf65d8d17a76126b260a49f2"

# Rule 28: DR4 calendar span from docs/LITERATURE_TRUTH.md:25-26,40 ("dr4_start_utc": "2014-07-25",
# "dr4_end_exclusive_utc": "2020-01-21", "The approved calendar span includes 2014-07-25 through 2020-01-20 UTC")
# and measured DR4 SsoObservation span in research/sso_coverage_measured_20261207.md
# (2014-07-25 10:45:09.934 to 2020-01-20 21:22:38.067 UTC, strictly inside [2014-07-25, 2020-01-21) UTC).
DR4_SPAN_START_UTC = "2014-07-25 00:00:00"
DR4_SPAN_END_UTC = "2020-01-21 00:00:00"

# Rule 28: End of reconstructed orbit in gaia_flp_20131219_21250328_v01.bsp from staged spk/aareadme.txt
# ("Gaia reconstructed orbit information from launch 2013-12-19 to the end of mission 2025-03-28 and the
# predicted orbit information of the spacecraft position after this date till April 2125") and
# research/delegated_vote_20261208_h2.txt Gate G6 (refuse epochs after 2025-03-28, predicted part).
GAIA_FLP_RECONSTRUCTED_END_UTC = "2025-03-28 00:00:00"


class GaiaSpiceError(ValueError):
    """Staged SPICE kernels, DE440s reader, or requested epoch cannot support a valid state."""


def require_spice():
    """Import spiceypy lazily so environments without it do not abort test collection."""
    try:
        import spiceypy as spice
        from spiceypy.utils.exceptions import SpiceyError
    except ImportError as exc:
        raise GaiaSpiceError(
            f"Missing required pinned package {SPICEYPY_PIN} (see requirements-cloud.txt)"
        ) from exc
    return spice, SpiceyError


def require_jplephem():
    """Import jplephem.spk.SPK lazily for DE440s Earth evaluation."""
    try:
        from jplephem.spk import SPK
    except ImportError as exc:
        raise GaiaSpiceError("DE440s Earth evaluation requires the jplephem package") from exc
    return SPK


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def utc_iso_to_mjd_tdb(iso_utc: str) -> float:
    with iers.conf.set_temp("auto_download", False):
        return float(Time(iso_utc, format="iso", scale="utc").tdb.mjd)


def mjd_tdb_to_et(mjd_tdb):
    return (np.asarray(mjd_tdb, dtype=np.float64) - J2000_MJD) * SECONDS_PER_DAY


def et_to_mjd_tdb(et_s):
    return np.asarray(et_s, dtype=np.float64) / SECONDS_PER_DAY + J2000_MJD


DR4_SPAN_START_MJD_TDB = utc_iso_to_mjd_tdb(DR4_SPAN_START_UTC)
DR4_SPAN_END_MJD_TDB = utc_iso_to_mjd_tdb(DR4_SPAN_END_UTC)
RECONSTRUCTED_END_MJD_TDB = utc_iso_to_mjd_tdb(GAIA_FLP_RECONSTRUCTED_END_UTC)
DR4_SPAN_START_ET = float(mjd_tdb_to_et(DR4_SPAN_START_MJD_TDB))
DR4_SPAN_END_ET = float(mjd_tdb_to_et(DR4_SPAN_END_MJD_TDB))
RECONSTRUCTED_END_ET = float(mjd_tdb_to_et(RECONSTRUCTED_END_MJD_TDB))


def loaded_spice_kernels() -> list[tuple[str, str]]:
    """Return resolved (path, filtyp) for every kernel currently in the CSPICE pool."""
    spice, _ = require_spice()
    count = int(spice.ktotal("ALL"))
    out: list[tuple[str, str]] = []
    for i in range(count):
        fname, filtyp, _, _ = spice.kdata(i, "ALL")
        out.append((str(Path(fname).resolve()), str(filtyp)))
    return out


def assert_only_expected_spice_kernels(expected_paths: Iterable[Path]) -> list[tuple[str, str]]:
    """Fail closed if the global CSPICE kernel pool contains any unexpected or extra kernel."""
    expected = sorted(str(Path(p).resolve()) for p in expected_paths)
    loaded = loaded_spice_kernels()
    loaded_paths = sorted(path for path, _ in loaded)
    if loaded_paths != expected:
        raise GaiaSpiceError(
            f"Unexpected SPICE kernel pool contents: loaded={loaded_paths!r}, expected={expected!r}"
        )
    return loaded


def parse_receipt(receipt_path: Path) -> dict[str, dict]:
    receipt = Path(receipt_path)
    if not receipt.is_file():
        raise GaiaSpiceError(f"Missing SPICE receipt file: {receipt}")
    entries: dict[str, dict] = {}
    for lineno, raw in enumerate(receipt.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line[0] == "#":
            continue
        fields = raw.split("\t")
        if len(fields) != 6:
            raise GaiaSpiceError(f"Malformed SPICE receipt line {lineno}: expected 6 columns")
        rel_path, url, size_str, digest, access_utc, headers = (f.strip() for f in fields)
        rel = Path(rel_path)
        if not rel_path or rel.is_absolute() or ".." in rel.parts or rel_path in entries:
            raise GaiaSpiceError(f"Invalid or duplicate path in receipt line {lineno}: {rel_path!r}")
        try:
            size = int(size_str)
        except ValueError as exc:
            raise GaiaSpiceError(f"Invalid byte size in receipt line {lineno}: {size_str!r}") from exc
        if size <= 0 or not SHA256_RE.fullmatch(digest):
            raise GaiaSpiceError(f"Invalid size or SHA-256 in receipt line {lineno}")
        entries[rel_path] = dict(
            path=rel_path, url=url, bytes=size, sha256=digest, access_utc=access_utc, headers=headers
        )
    if not entries:
        raise GaiaSpiceError(f"Empty SPICE receipt file: {receipt}")
    return entries


def verify_staged_kernels(
    kernel_dir: Path,
    *,
    receipt_path: Path | None = None,
    required_kernels: tuple[str, ...] = DEFAULT_KERNELS,
) -> dict[str, dict]:
    """Verify exact bytes and SHA-256 of every receipted file before loading any kernel."""
    root = Path(kernel_dir).resolve()
    if not root.is_dir():
        raise GaiaSpiceError(f"Missing SPICE kernel directory: {root}")
    entries = parse_receipt(root / DEFAULT_RECEIPT_REL if receipt_path is None else Path(receipt_path))
    for rel_path in required_kernels:
        if rel_path not in entries:
            raise GaiaSpiceError(f"Required kernel missing from receipt: {rel_path}")
    verified: dict[str, dict] = {}
    for rel_path, record in entries.items():
        local = (root / rel_path).resolve()
        try:
            local.relative_to(root)
        except ValueError as exc:
            raise GaiaSpiceError(f"Receipt path escapes kernel directory: {rel_path}") from exc
        if not local.is_file():
            raise GaiaSpiceError(f"Missing staged SPICE file: {local}")
        if local.stat().st_size != record["bytes"] or sha256_file(local) != record["sha256"]:
            raise GaiaSpiceError(f"Byte size or SHA-256 mismatch for {rel_path}")
        verified[rel_path] = dict(record, local_path=str(local))
    return verified


def spk_targets_and_centers(spk_path: Path) -> tuple[set[int], set[int]]:
    """Inspect DAF descriptors of an SPK file without loading it into the global kernel pool."""
    spice, SpiceyError = require_spice()
    targets: set[int] = set()
    centers: set[int] = set()
    try:
        handle = spice.dafopr(str(spk_path))
    except SpiceyError as exc:
        raise GaiaSpiceError(f"Failed to open SPK file {spk_path}: {exc}") from exc
    try:
        spice.dafbfs(handle)
        while spice.daffna():
            _, ic = spice.dafus(spice.dafgs(5), 2, 6)
            targets.add(int(ic[0]))
            centers.add(int(ic[1]))
    except SpiceyError as exc:
        raise GaiaSpiceError(f"Failed to inspect SPK segments in {spk_path}: {exc}") from exc
    finally:
        spice.dafcls(handle)
    return targets, centers


def spk_coverage_intervals(
    spk_paths: list[Path], chain_bodies: tuple[int, ...] = DEFAULT_CHAIN_BODIES,
) -> tuple[tuple[float, float], ...]:
    spice, SpiceyError = require_spice()
    if not spk_paths or not chain_bodies:
        raise GaiaSpiceError("SPK files and chain bodies are required to determine coverage")
    combined = None
    for body in chain_bodies:
        body_win = spice.cell_double(SPK_CELL_CAPACITY)
        for spk in spk_paths:
            try:
                spice.spkcov(str(spk), int(body), body_win)
            except SpiceyError as exc:
                raise GaiaSpiceError(f"Failed reading SPK coverage for body {body}: {exc}") from exc
        if spice.wncard(body_win) == 0:
            raise GaiaSpiceError(f"Body {body} has no SPK coverage in staged kernels")
        combined = body_win if combined is None else spice.wnintd(combined, body_win)
    count = spice.wncard(combined)
    if count == 0:
        raise GaiaSpiceError("Empty combined SPK coverage across chain bodies")
    return tuple((float(a), float(b)) for a, b in (spice.wnfetd(combined, i) for i in range(count)))


class GaiaGeocentricTrajectory:
    """Fail-closed H2 provider: Gaia geocentric state (-123 wrt 399) from gaia_flp ONLY.

    No planetary kernel is allowed in the global CSPICE kernel pool. CSPICE is not
    thread-safe; parallel callers must use separate processes.
    """

    def __init__(
        self,
        kernel_dir: Path,
        *,
        receipt_path: Path | None = None,
        kernel: str = GAIA_FLP_KERNEL,
        enforce_dr4_span: bool = True,
        span_mjd_tdb: tuple[float, float] | None = None,
        reconstructed_end_mjd_tdb: float | None = RECONSTRUCTED_END_MJD_TDB,
    ):
        spice, _ = require_spice()
        # Fail closed if any kernel (especially a planetary kernel) is already in the CSPICE pool.
        assert_only_expected_spice_kernels(())
        self.verified = verify_staged_kernels(
            kernel_dir, receipt_path=receipt_path, required_kernels=(kernel,)
        )
        self.kernel_rel = str(kernel)
        self.kernel_path = Path(self.verified[self.kernel_rel]["local_path"]).resolve()
        self.kernel_sha256 = str(self.verified[self.kernel_rel]["sha256"])
        self.kernel_bytes = int(self.verified[self.kernel_rel]["bytes"])
        self.target = GAIA_NAIF_ID
        self.observer = EARTH_NAIF_ID
        self.frame = SPICE_FRAME
        self.enforce_dr4_span = bool(enforce_dr4_span)
        if span_mjd_tdb is not None:
            lo_mjd, hi_mjd = float(span_mjd_tdb[0]), float(span_mjd_tdb[1])
            if not (math.isfinite(lo_mjd) and math.isfinite(hi_mjd) and lo_mjd < hi_mjd):
                raise GaiaSpiceError("Invalid span_mjd_tdb bounds")
            self.span_et = (float(mjd_tdb_to_et(lo_mjd)), float(mjd_tdb_to_et(hi_mjd)))
        elif self.enforce_dr4_span:
            self.span_et = (DR4_SPAN_START_ET, DR4_SPAN_END_ET)
        else:
            self.span_et = None
        if reconstructed_end_mjd_tdb is not None:
            rec_mjd = float(reconstructed_end_mjd_tdb)
            if not math.isfinite(rec_mjd):
                raise GaiaSpiceError("Nonfinite reconstructed_end_mjd_tdb")
            self.reconstructed_end_et: float | None = float(mjd_tdb_to_et(rec_mjd))
        else:
            self.reconstructed_end_et = None

        self._loaded = False
        self._closed = False
        try:
            targets, centers = spk_targets_and_centers(self.kernel_path)
            if targets != {GAIA_NAIF_ID} or centers != {EARTH_NAIF_ID}:
                raise GaiaSpiceError(
                    f"Geocentric kernel {self.kernel_rel} must contain only target {GAIA_NAIF_ID} "
                    f"centered on {EARTH_NAIF_ID}; found targets={sorted(targets)}, centers={sorted(centers)}"
                )
            self.coverage_et = spk_coverage_intervals(
                [self.kernel_path], chain_bodies=GEOCENTRIC_CHAIN_BODIES
            )
            spice.furnsh(str(self.kernel_path))
            self._loaded = True
            assert_only_expected_spice_kernels((self.kernel_path,))
        except Exception as exc:
            self.close()
            if isinstance(exc, GaiaSpiceError):
                raise
            raise GaiaSpiceError(f"Failed to load verified geocentric Gaia SPK: {exc}") from exc

    def close(self) -> None:
        if not self._closed:
            if self._loaded:
                spice, _ = require_spice()
                spice.unload(str(self.kernel_path))
                self._loaded = False
            self._closed = True

    def __enter__(self) -> GaiaGeocentricTrajectory:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _require_open_and_valid(self, ets: np.ndarray) -> None:
        if self._closed:
            raise GaiaSpiceError("GaiaGeocentricTrajectory is closed")
        assert_only_expected_spice_kernels((self.kernel_path,))
        if not np.isfinite(ets).all():
            raise GaiaSpiceError("Nonfinite TDB epoch requested from geocentric SPICE reader")
        if self.reconstructed_end_et is not None and np.any(ets >= self.reconstructed_end_et):
            bad = float(ets.ravel()[np.flatnonzero(ets.ravel() >= self.reconstructed_end_et)[0]])
            raise GaiaSpiceError(
                f"Requested epoch ET {bad:.6f} s is in or after the predicted part ({GAIA_FLP_RECONSTRUCTED_END_UTC} UTC)"
            )
        if self.span_et is not None:
            lo_span, hi_span = self.span_et
            in_span = (ets >= lo_span) & (ets < hi_span)
            if not in_span.all():
                bad = float(ets.ravel()[np.flatnonzero(~in_span.ravel())[0]])
                raise GaiaSpiceError(f"Requested epoch ET {bad:.6f} s is outside allowed DR4 span")
        covered = np.zeros(ets.shape, dtype=bool)
        for lo, hi in self.coverage_et:
            covered |= (ets >= lo) & (ets <= hi)
        if not covered.all():
            bad = float(ets.ravel()[np.flatnonzero(~covered.ravel())[0]])
            raise GaiaSpiceError(f"Requested epoch ET {bad:.6f} s is outside SPICE kernel coverage")

    def positions_et(self, ets_s) -> np.ndarray:
        """Geocentric Gaia position vectors (km, J2000/ICRS) at TDB ET seconds past J2000."""
        spice, SpiceyError = require_spice()
        ets = np.asarray(ets_s, dtype=np.float64)
        if ets.ndim != 1:
            raise GaiaSpiceError("Expected a 1D array of TDB epochs")
        self._require_open_and_valid(ets)
        pos = np.empty((len(ets), 3), dtype=np.float64)
        try:
            for i, et in enumerate(ets):
                vec, _ = spice.spkgps(self.target, float(et), self.frame, self.observer)
                pos[i] = vec
        except SpiceyError as exc:
            raise GaiaSpiceError(f"SPICE geocentric position evaluation failed: {exc}") from exc
        if not np.isfinite(pos).all():
            raise GaiaSpiceError("Nonfinite SPICE geocentric position vector")
        return pos

    def state_et(self, et_s: float) -> tuple[np.ndarray, np.ndarray]:
        et = float(et_s)
        if not math.isfinite(et):
            raise GaiaSpiceError("Nonfinite TDB epoch requested from geocentric SPICE reader")
        pos, vel = self.states_et(np.array([et], dtype=np.float64))
        return pos[0], vel[0]

    def states_et(self, ets_s) -> tuple[np.ndarray, np.ndarray]:
        """Geocentric Gaia state vectors (km, km/s, J2000/ICRS) at TDB ET seconds past J2000."""
        spice, SpiceyError = require_spice()
        ets = np.asarray(ets_s, dtype=np.float64)
        if ets.ndim != 1:
            raise GaiaSpiceError("Expected a 1D array of TDB epochs")
        self._require_open_and_valid(ets)
        pos = np.empty((len(ets), 3), dtype=np.float64)
        vel = np.empty((len(ets), 3), dtype=np.float64)
        try:
            for i, et in enumerate(ets):
                state, _ = spice.spkgeo(self.target, float(et), self.frame, self.observer)
                pos[i], vel[i] = state[:3], state[3:]
        except SpiceyError as exc:
            raise GaiaSpiceError(f"SPICE geocentric state evaluation failed: {exc}") from exc
        if not (np.isfinite(pos).all() and np.isfinite(vel).all()):
            raise GaiaSpiceError("Nonfinite SPICE geocentric state vector")
        return pos, vel

    def positions_mjd(self, mjds_tdb) -> np.ndarray:
        """Geocentric Gaia position vectors (AU, ICRS) at TDB MJDs."""
        return self.positions_et(mjd_tdb_to_et(mjds_tdb)) / AU_KM

    def state_mjd(self, mjd_tdb: float) -> tuple[np.ndarray, np.ndarray]:
        pos_km, vel_kms = self.state_et(float(mjd_tdb_to_et(mjd_tdb)))
        return pos_km / AU_KM, vel_kms / AU_PER_DAY_TO_KM_PER_S

    state = state_mjd

    def states_mjd(self, mjds_tdb) -> tuple[np.ndarray, np.ndarray]:
        pos_km, vel_kms = self.states_et(mjd_tdb_to_et(mjds_tdb))
        return pos_km / AU_KM, vel_kms / AU_PER_DAY_TO_KM_PER_S


class DE440sEphemeris:
    """Verified local DE440s SPK reader using the identical file and Astropy API as moving_objects.

    Never loads any planetary kernel into the global CSPICE pool.
    """

    def __init__(self, spk_path: Path, *, verify_pin: bool = True):
        SPK = require_jplephem()
        path = Path(spk_path).resolve()
        if not path.is_file():
            raise GaiaSpiceError(f"Missing DE440s SPK file: {path}")
        self.path = path
        self.bytes = int(path.stat().st_size)
        self.sha256 = sha256_file(path)
        if verify_pin and not self.is_de440s():
            raise GaiaSpiceError(
                f"DE440s SPK file {path} does not match pinned staged DE440s "
                f"(got bytes={self.bytes}, sha256={self.sha256}; "
                f"expected bytes={STAGED_DE440S_BYTES}, sha256={STAGED_DE440S_SHA256})"
            )
        try:
            spk = SPK.open(str(path))
        except Exception as exc:
            raise GaiaSpiceError(f"Failed to open DE440s SPK file {path}: {exc}") from exc
        try:
            required_pairs = ((SSB_NAIF_ID, EMB_NAIF_ID), (EMB_NAIF_ID, EARTH_NAIF_ID), (SSB_NAIF_ID, SUN_NAIF_ID))
            starts, ends = [], []
            for pair in required_pairs:
                try:
                    seg = spk[pair]
                except KeyError as exc:
                    raise GaiaSpiceError(f"SPK file {path} missing required segment {pair}") from exc
                starts.append(float(seg.start_jd) - JD_MJD_OFFSET)
                ends.append(float(seg.end_jd) - JD_MJD_OFFSET)
            self.coverage_mjd_tdb = (max(starts), min(ends))
            if self.coverage_mjd_tdb[0] >= self.coverage_mjd_tdb[1]:
                raise GaiaSpiceError(f"SPK file {path} has empty common Earth/Sun coverage")
            self._comments = spk.comments()
        finally:
            spk.close()

    def comments(self) -> str:
        return self._comments

    def is_de440s(self) -> bool:
        """Decide DE440s identity strictly by pinned staged byte size and SHA-256 (r407 L2/L3)."""
        return self.bytes == STAGED_DE440S_BYTES and self.sha256 == STAGED_DE440S_SHA256

    def _check_mjds(self, mjds_tdb) -> np.ndarray:
        mjds = np.asarray(mjds_tdb, dtype=np.float64)
        if mjds.ndim != 1:
            raise GaiaSpiceError("Expected a 1D array of TDB MJDs")
        if not np.isfinite(mjds).all():
            raise GaiaSpiceError("Nonfinite TDB MJD requested from DE440s reader")
        lo, hi = self.coverage_mjd_tdb
        if np.any((mjds < lo) | (mjds > hi)):
            bad = float(mjds[np.flatnonzero((mjds < lo) | (mjds > hi))[0]])
            raise GaiaSpiceError(f"Requested MJD {bad:.6f} is outside DE440s coverage [{lo:.6f}, {hi:.6f}]")
        return mjds

    def earth_positions_mjd(self, mjds_tdb) -> np.ndarray:
        """Earth barycentric position (AU, ICRS; Earth 399, NOT EMB) via Astropy's DE440s API."""
        mjds = self._check_mjds(mjds_tdb)
        with iers.conf.set_temp("auto_download", False), solar_system_ephemeris.set(str(self.path)):
            epochs = Time(mjds, format="mjd", scale="tdb")
            pos = get_body_barycentric("earth", epochs)
            arr = np.asarray(pos.xyz.to_value(u.au).T, dtype=np.float64)
        if not np.isfinite(arr).all():
            raise GaiaSpiceError("Nonfinite Earth position from DE440s reader")
        return arr

    def earth_states_mjd(self, mjds_tdb) -> tuple[np.ndarray, np.ndarray]:
        """Earth barycentric state (AU, AU/d, ICRS; Earth 399, NOT EMB) via Astropy's DE440s API."""
        mjds = self._check_mjds(mjds_tdb)
        with iers.conf.set_temp("auto_download", False), solar_system_ephemeris.set(str(self.path)):
            epochs = Time(mjds, format="mjd", scale="tdb")
            pos, vel = get_body_barycentric_posvel("earth", epochs)
            p_arr = np.asarray(pos.xyz.to_value(u.au).T, dtype=np.float64)
            v_arr = np.asarray(vel.xyz.to_value(u.au / u.day).T, dtype=np.float64)
        if not (np.isfinite(p_arr).all() and np.isfinite(v_arr).all()):
            raise GaiaSpiceError("Nonfinite Earth state from DE440s reader")
        return p_arr, v_arr

    def sun_states_mjd(self, mjds_tdb) -> tuple[np.ndarray, np.ndarray]:
        """Sun barycentric state (AU, AU/d, ICRS) from the exact same DE440s file."""
        mjds = self._check_mjds(mjds_tdb)
        with iers.conf.set_temp("auto_download", False), solar_system_ephemeris.set(str(self.path)):
            epochs = Time(mjds, format="mjd", scale="tdb")
            pos, vel = get_body_barycentric_posvel("sun", epochs)
            p_arr = np.asarray(pos.xyz.to_value(u.au).T, dtype=np.float64)
            v_arr = np.asarray(vel.xyz.to_value(u.au / u.day).T, dtype=np.float64)
        if not (np.isfinite(p_arr).all() and np.isfinite(v_arr).all()):
            raise GaiaSpiceError("Nonfinite Sun state from DE440s reader")
        return p_arr, v_arr


def _earth_from_spk_object(spk, mjds: np.ndarray, *, positions_only: bool):
    """Evaluate Earth (0->3 plus 3->399) directly on an open jplephem.spk.SPK object."""
    try:
        seg_emb = spk[SSB_NAIF_ID, EMB_NAIF_ID]
        seg_earth = spk[EMB_NAIF_ID, EARTH_NAIF_ID]
    except KeyError as exc:
        raise GaiaSpiceError(f"DE440s SPK object missing required Earth segments: {exc}") from exc
    lo = max(float(seg_emb.start_jd), float(seg_earth.start_jd)) - JD_MJD_OFFSET
    hi = min(float(seg_emb.end_jd), float(seg_earth.end_jd)) - JD_MJD_OFFSET
    if np.any((mjds < lo) | (mjds > hi)):
        bad = float(mjds[np.flatnonzero((mjds < lo) | (mjds > hi))[0]])
        raise GaiaSpiceError(f"Requested MJD {bad:.6f} is outside DE440s SPK coverage [{lo:.6f}, {hi:.6f}]")
    jd1 = np.full(mjds.shape, JD_MJD_OFFSET, dtype=np.float64)
    if positions_only:
        p_km = (seg_emb.compute(jd1, mjds) + seg_earth.compute(jd1, mjds)).T
        p_au = np.asarray(p_km / AU_KM, dtype=np.float64)
        if not np.isfinite(p_au).all():
            raise GaiaSpiceError("Nonfinite Earth position from DE440s SPK object")
        return p_au
    p_emb, v_emb = seg_emb.compute_and_differentiate(jd1, mjds)
    p_e, v_e = seg_earth.compute_and_differentiate(jd1, mjds)
    p_au = np.asarray((p_emb + p_e).T / AU_KM, dtype=np.float64)
    v_aud = np.asarray((v_emb + v_e).T / AU_KM, dtype=np.float64)
    if not (np.isfinite(p_au).all() and np.isfinite(v_aud).all()):
        raise GaiaSpiceError("Nonfinite Earth state from DE440s SPK object")
    return p_au, v_aud


def earth_barycentric_positions_mjd(de440s, mjds_tdb) -> np.ndarray:
    """Evaluate Earth (399, NOT EMB) barycentric positions (AU, ICRS) from a caller-provided DE440s object."""
    mjds = np.asarray(mjds_tdb, dtype=np.float64)
    if mjds.ndim != 1:
        raise GaiaSpiceError("Expected a 1D array of TDB MJDs")
    if not np.isfinite(mjds).all():
        raise GaiaSpiceError("Nonfinite TDB MJD requested for Earth position")
    if isinstance(de440s, DE440sEphemeris):
        return de440s.earth_positions_mjd(mjds)
    if isinstance(de440s, (str, Path)):
        return DE440sEphemeris(Path(de440s)).earth_positions_mjd(mjds)
    SPK = require_jplephem()
    if isinstance(de440s, SPK):
        return _earth_from_spk_object(de440s, mjds, positions_only=True)
    raise GaiaSpiceError(f"Unsupported DE440s object type: {type(de440s).__name__}")


def earth_barycentric_states_mjd(de440s, mjds_tdb) -> tuple[np.ndarray, np.ndarray]:
    """Evaluate Earth (399, NOT EMB) barycentric states (AU, AU/d, ICRS) from a caller-provided DE440s object."""
    mjds = np.asarray(mjds_tdb, dtype=np.float64)
    if mjds.ndim != 1:
        raise GaiaSpiceError("Expected a 1D array of TDB MJDs")
    if not np.isfinite(mjds).all():
        raise GaiaSpiceError("Nonfinite TDB MJD requested for Earth state")
    if isinstance(de440s, DE440sEphemeris):
        return de440s.earth_states_mjd(mjds)
    if isinstance(de440s, (str, Path)):
        return DE440sEphemeris(Path(de440s)).earth_states_mjd(mjds)
    SPK = require_jplephem()
    if isinstance(de440s, SPK):
        return _earth_from_spk_object(de440s, mjds, positions_only=False)
    raise GaiaSpiceError(f"Unsupported DE440s object type: {type(de440s).__name__}")


def gaia_barycentric_positions_mjd(
    geocentric: GaiaGeocentricTrajectory, de440s, mjds_tdb,
) -> np.ndarray:
    """Combine geocentric Gaia from gaia_flp with Earth (399) from the caller's DE440s object (AU, ICRS)."""
    if not isinstance(geocentric, GaiaGeocentricTrajectory):
        raise GaiaSpiceError("geocentric must be a GaiaGeocentricTrajectory")
    g_pos_au = geocentric.positions_mjd(mjds_tdb)
    e_pos_au = earth_barycentric_positions_mjd(de440s, mjds_tdb)
    total = e_pos_au + g_pos_au
    if not np.isfinite(total).all():
        raise GaiaSpiceError("Nonfinite combined barycentric Gaia position")
    return total


def gaia_barycentric_states_mjd(
    geocentric: GaiaGeocentricTrajectory, de440s, mjds_tdb,
) -> tuple[np.ndarray, np.ndarray]:
    """Combine geocentric Gaia state from gaia_flp with Earth (399) from caller's DE440s object (AU, AU/d, ICRS)."""
    if not isinstance(geocentric, GaiaGeocentricTrajectory):
        raise GaiaSpiceError("geocentric must be a GaiaGeocentricTrajectory")
    g_pos_au, g_vel_aud = geocentric.states_mjd(mjds_tdb)
    e_pos_au, e_vel_aud = earth_barycentric_states_mjd(de440s, mjds_tdb)
    pos = e_pos_au + g_pos_au
    vel = e_vel_aud + g_vel_aud
    if not (np.isfinite(pos).all() and np.isfinite(vel).all()):
        raise GaiaSpiceError("Nonfinite combined barycentric Gaia state")
    return pos, vel


def gaia_barycentric_state_mjd(
    geocentric: GaiaGeocentricTrajectory, de440s, mjd_tdb: float,
) -> tuple[np.ndarray, np.ndarray]:
    mjd = float(mjd_tdb)
    if not math.isfinite(mjd):
        raise GaiaSpiceError("Nonfinite TDB MJD requested")
    pos, vel = gaia_barycentric_states_mjd(geocentric, de440s, np.array([mjd], dtype=np.float64))
    return pos[0], vel[0]


class GaiaSpiceTrajectory:
    """Legacy multi-kernel SPICE reader retained for tools/measure_gaia_spice.py (spicemeas1)."""

    def __init__(
        self,
        kernel_dir: Path,
        *,
        receipt_path: Path | None = None,
        kernels: tuple[str, ...] = DEFAULT_KERNELS,
        target: int = GAIA_NAIF_ID,
        observer: int = SSB_NAIF_ID,
        frame: str = SPICE_FRAME,
        chain_bodies: tuple[int, ...] = DEFAULT_CHAIN_BODIES,
    ):
        spice, _ = require_spice()
        self.verified = verify_staged_kernels(kernel_dir, receipt_path=receipt_path, required_kernels=kernels)
        self.target, self.observer, self.frame = int(target), int(observer), str(frame)
        self._loaded: list[str] = []
        self._closed = False
        try:
            spk_paths = [Path(self.verified[r]["local_path"]) for r in kernels if r.lower().endswith(".bsp")]
            self.coverage_et = spk_coverage_intervals(spk_paths, chain_bodies=chain_bodies)
            for rel in kernels:
                local = self.verified[rel]["local_path"]
                spice.furnsh(local)
                self._loaded.append(local)
        except Exception as exc:
            self.close()
            if isinstance(exc, GaiaSpiceError):
                raise
            raise GaiaSpiceError(f"Failed to load verified SPICE kernels: {exc}") from exc

    def close(self) -> None:
        if not self._closed:
            if self._loaded:
                spice, _ = require_spice()
                for path in reversed(self._loaded):
                    spice.unload(path)
                self._loaded.clear()
            self._closed = True

    def __enter__(self) -> GaiaSpiceTrajectory:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _require_open_and_covered(self, ets: np.ndarray) -> None:
        if self._closed:
            raise GaiaSpiceError("GaiaSpiceTrajectory is closed")
        if not np.isfinite(ets).all():
            raise GaiaSpiceError("Nonfinite TDB epoch requested from SPICE reader")
        covered = np.zeros(ets.shape, dtype=bool)
        for lo, hi in self.coverage_et:
            covered |= (ets >= lo) & (ets <= hi)
        if not covered.all():
            bad = float(ets.ravel()[np.flatnonzero(~covered.ravel())[0]])
            raise GaiaSpiceError(f"Requested epoch ET {bad:.6f} s is outside SPICE kernel coverage")

    def state_et(self, et_s: float) -> tuple[np.ndarray, np.ndarray]:
        et = float(et_s)
        if not math.isfinite(et):
            raise GaiaSpiceError("Nonfinite TDB epoch requested from SPICE reader")
        pos, vel = self.states_et(np.array([et], dtype=np.float64))
        return pos[0], vel[0]

    def states_et(self, ets_s) -> tuple[np.ndarray, np.ndarray]:
        spice, SpiceyError = require_spice()
        ets = np.asarray(ets_s, dtype=np.float64)
        if ets.ndim != 1:
            raise GaiaSpiceError("Expected a 1D array of TDB epochs")
        self._require_open_and_covered(ets)
        pos, vel = np.empty((len(ets), 3), dtype=np.float64), np.empty((len(ets), 3), dtype=np.float64)
        try:
            for i, et in enumerate(ets):
                state, _ = spice.spkgeo(self.target, float(et), self.frame, self.observer)
                pos[i], vel[i] = state[:3], state[3:]
        except SpiceyError as exc:
            raise GaiaSpiceError(f"SPICE state evaluation failed: {exc}") from exc
        if not (np.isfinite(pos).all() and np.isfinite(vel).all()):
            raise GaiaSpiceError("Nonfinite SPICE state vector")
        return pos, vel

    def state(self, mjd_tdb: float) -> tuple[np.ndarray, np.ndarray]:
        pos_km, vel_kms = self.state_et(float(mjd_tdb_to_et(mjd_tdb)))
        return pos_km / AU_KM, vel_kms / AU_PER_DAY_TO_KM_PER_S

    def states_mjd(self, mjds_tdb) -> tuple[np.ndarray, np.ndarray]:
        pos_km, vel_kms = self.states_et(mjd_tdb_to_et(mjds_tdb))
        return pos_km / AU_KM, vel_kms / AU_PER_DAY_TO_KM_PER_S
