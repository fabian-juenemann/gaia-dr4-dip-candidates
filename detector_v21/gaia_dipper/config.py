"""Configuration, provenance, and safe environment handling (never logs secrets)."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import subprocess
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote

GAIA_TIME_ZERO_BJD_TCB: float = 2455197.5
AIP_TAP_URL: str = "https://gaia.aip.de/tap"
ARI_TAP_URL: str = "https://gaia.ari.uni-heidelberg.de/tap"
ESA_TAP_URL: str = "https://gea.esac.esa.int/tap-server/tap"
OBSPM_TAP_URL: str = "https://gaia.obspm.fr/tap-server/tap"
GAIA_TAP_MIRROR_URLS: dict[str, str] = {
    "aip": AIP_TAP_URL,
    "ari": ARI_TAP_URL,
    "esa": ESA_TAP_URL,
    "obspm": OBSPM_TAP_URL,
}
GAIA_TAP_MIRROR_ORDER: tuple[str, ...] = ("aip", "ari", "esa", "obspm")
DEV_PROBE_SOURCE_ID: int = 30343944744320
ESA_DR4_BF_OPH_SOURCE_ID: int = 4111834567779557376

# Exact ESA Gaia DR4 DataLink `retrieval_type` product names (dr4#datamodel)
DR4_DL_EPOCH_PHOTOMETRY: str = "EPOCH_PHOTOMETRY"
DR4_DL_EPOCH_PHOTOMETRY_CCD: str = "EPOCH_PHOTOMETRY_CCD"
DR4_DL_EPOCH_ASTROMETRY: str = "EPOCH_ASTROMETRY"
DR4_DL_EPOCH_FLAGS_VARI: str = "EPOCH_FLAGS_VARI"
DR4_DL_EPOCH_SPECTRUM_XP_CROWDING: str = "EPOCH_SPECTRUM_XP_CROWDING"
DR4_DL_EPOCH_SPECTRUM_XP: str = "EPOCH_SPECTRUM_XP"
DR4_DL_MEAN_SPECTRUM_XP: str = "MEAN_SPECTRUM_XP"
DR4_DL_EPOCH_SPECTRUM_RVS: str = "EPOCH_SPECTRUM_RVS"
DR4_DL_MEAN_SPECTRUM_RVS: str = "MEAN_SPECTRUM_RVS"
DR4_DL_RESIDUAL_IMAGE: str = "RESIDUAL_IMAGE"

DR4_DATALINK_RETRIEVAL_TYPES: tuple[str, ...] = (
    DR4_DL_EPOCH_PHOTOMETRY,
    DR4_DL_EPOCH_PHOTOMETRY_CCD,
    DR4_DL_EPOCH_ASTROMETRY,
    DR4_DL_EPOCH_FLAGS_VARI,
    DR4_DL_EPOCH_SPECTRUM_XP_CROWDING,
    DR4_DL_EPOCH_SPECTRUM_XP,
    DR4_DL_MEAN_SPECTRUM_XP,
    DR4_DL_EPOCH_SPECTRUM_RVS,
    DR4_DL_MEAN_SPECTRUM_RVS,
    DR4_DL_RESIDUAL_IMAGE,
)

# Official ESA Gaia DR4 `spurious_signal` predicate (cosmos.esa.int/web/gaia-users/archive/writing-queries)
DR4_SPURIOUS_SIGNAL_FLAGGED_SQL: str = (
    "(phot_g_scanangle_sig24 > 7.984 OR ("
    "phot_g_scanangle_sig24 BETWEEN 5.469 AND 7.984 "
    "AND astro_scanangle_sig35 IS NOT NULL "
    "AND astro_scanangle_sig35 > 3.715))"
)
DR4_SPURIOUS_SIGNAL_CLEAN_SQL: str = (
    f"(phot_g_scanangle_sig24 IS NULL OR NOT {DR4_SPURIOUS_SIGNAL_FLAGGED_SQL})"
)

# Official ESA Gaia & archive acknowledgements (Astronomy Publishing Best Practices)
OFFICIAL_GAIA_ACKNOWLEDGEMENT: str = (
    "This work has made use of data from the European Space Agency (ESA) mission Gaia "
    "(https://www.cosmos.esa.int/gaia), processed by the Gaia Data Processing and Analysis "
    "Consortium (DPAC, https://www.cosmos.esa.int/web/gaia/dpac/consortium). Funding for the "
    "DPAC has been provided by national institutions, in particular the institutions "
    "participating in the Gaia Multilateral Agreement."
)
GAIA_AIP_ACKNOWLEDGEMENT: str = (
    "Data access was supported by the Gaia@AIP archive service (https://gaia.aip.de), "
    "hosted by the Leibniz Institute for Astrophysics Potsdam (AIP)."
)
EXTERNAL_ARCHIVES_ACKNOWLEDGEMENT: str = (
    "External candidate vetting used the SIMBAD database and VizieR catalogue access tool "
    "(CDS Strasbourg & Harvard CfA mirror), the AAVSO International Variable Star Index (VSX), "
    "NASA/IPAC IRSA (ZTF, AllWISE, NEOWISE-R), STScI MAST (TESS/K2), the DESI Legacy Imaging "
    "Surveys DR10 / Pan-STARRS1, IMCCE SkyBoT, and radio catalogues (VLASS/RACS/NVSS via VizieR)."
)

# Fixed Phase-1 injection grid from GOAL.md Section 3
INJECTION_AMPLITUDES: tuple[float, ...] = (0.05, 0.10)
INJECTION_DURATIONS_DAYS: tuple[float, ...] = (2.0, 10.0, 30.0)
INJECTION_SIGNS: tuple[str, ...] = ("dip", "brightening")

# Fixed statistical acceptance targets from GOAL.md Section 3
FPR_UPPER95_TARGET: float = 0.001        # <= 0.1%
ARTIFACT_FPR_UPPER95_TARGET: float = 0.01  # <= 1.0%
RECALL_SAMPLED_10PCT_LOWER95_TARGET: float = 0.90
RECALL_SAMPLED_5PCT_LOWER95_TARGET: float = 0.65
TRIAGE_BUDGET_PER_10K: int = 10

# Forbidden secret substrings in any exported artifact/log
SECRET_ENV_KEYS: tuple[str, ...] = (
    "GAIA_AIP_TOKEN",
    "ESA_GAIA_PASS",
    "ZENODO_TOKEN",
    "ZENODO_SANDBOX_TOKEN",
    "GITHUB_TOKEN",
    "OPENAI_API_KEY",
    "GCS_PRIVATE_KEY",
)

_PEM_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?:.*?-----END [A-Z0-9 ]*PRIVATE KEY-----|.*)",
    flags=re.DOTALL,
)
_AUTH_SCHEME_TOKEN_RE = re.compile(
    r"\b((?i:Bearer|Token|Basic))\s+(?!(?:[a-z]{1,15})\b)([A-Za-z0-9._~+/=-]{8,})"
)
_URL_CREDENTIALS_RE = re.compile(
    r"(https?://[^:@/\s]+:)([^@/\s]{4,})(@)"
)
_QUERY_SECRET_RE = re.compile(
    r"(?i)([?&](?:access_token|api_key|apikey|token|password|secret)=)([^&\s\"']+)"
)

_DOTENV_CACHE: dict[Path, tuple[tuple[int, int], dict[str, str]]] = {}
_GCS_KEY_SECRETS_CACHE: dict[Path, tuple[tuple[int, int], tuple[str, ...]]] = {}


@dataclass(frozen=True)
class AuthorInfo:
    name: str
    orcid: str


@dataclass(frozen=True)
class EligibilityConfig:
    """Frozen source & transit eligibility rules (GOAL.md M1/M3)."""

    min_valid_g_transits: int = 15
    min_time_baseline_days: float = 100.0
    min_positive_flux: float = 1.0
    max_rel_flux_err: float = 0.25
    reject_variability_g_flag: bool = True
    # NOTE (M1 empirical finding on Gaia DR3 probe 30343944744320):
    # photometry_flag_noisy_data marks source-wide excess scatter (True for ALL transits
    # of bright/variable stars), NOT isolated bad transits. Never blindly reject it!
    reject_photometry_noisy_flag: bool = False
    # Minimum number of AF CCD observations per G transit (nominal is 8-9; >=5 filters broken transits)
    min_g_transit_n_obs: int = 5
    # Minimum distinct transit_id count required after filtering
    min_distinct_transit_ids: int = 15
    # Optional bright/faint bounds (None = disabled)
    min_g_mag: float | None = None
    max_g_mag: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DetectorConfig:
    """M0 two-sided multi-transit transient/dipper detector configuration."""

    # Window durations in days scanned across each light curve
    window_days: tuple[float, ...] = (2.0, 5.0, 10.0, 20.0, 35.0)
    # Minimum distinct FoV transits required inside a candidate event window
    min_event_transits: int = 2
    # Minimum time separation (days) between two transits to count as distinct FoV transits
    # (Gaia FoV spacing is ~106.5 min = 0.07396 d; duplicate transit_ids are already excluded)
    min_distinct_fov_sep_days: float = 0.02
    # Minimum relative amplitude (|delta_flux| / baseline) for an individual transit to contribute
    min_transit_rel_amp: float = 0.025
    # Minimum per-transit robust z-score to prevent a single huge outlier + noise point from triggering
    min_transit_z: float = 2.5
    # Minimum mean relative amplitude of marked event transits
    min_event_rel_amp: float = 0.03
    # Minimum fraction of in-window transits that agree in sign & exceed half the peak amplitude
    # (rejects erratic noise bursts or sharp alternating oscillations)
    min_window_consistency: float = 0.60
    # Leave-one-out dominance guard: second-strongest transit must also carry substantial evidence
    min_second_transit_z: float = 2.5
    min_second_transit_rel_amp: float = 0.025
    # Maximum fraction of total light curve occupied by a single "localized" event
    # (prevents periodic/global variability from looking like a localized transient)
    max_event_transit_fraction: float = 0.35
    # Cap on single-transit z contribution when summing window score (limits 1-point glitch dominance)
    per_transit_z_cap: float = 12.0
    # Noise floor inflation factor applied to formal flux errors vs robust out-of-window MAD
    use_out_of_window_baseline: bool = True
    # Minimum out-of-window baseline points required
    min_baseline_points: int = 10
    # Reject sources flagged in vari_spurious_signals or extreme persistent scatter?
    # Note: we report diagnostics separately; soft/hard veto flags are explicit below.
    apply_periodic_veto: bool = False
    # Decision score threshold (calibrated ONCE on VAL in M3)
    score_threshold: float = 6.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def config_hash(self) -> str:
        raw = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]


def _default_repo_root() -> Path:
    return Path(__file__).resolve().parent.parent.parent


def load_dotenv_file(env_path: Path | None = None) -> dict[str, str]:
    """Parse KEY=VALUE pairs from .env without mutating stdout/logs (mtime-cached)."""
    if env_path is None:
        cwd_env = Path.cwd() / ".env"
        repo_env = _default_repo_root() / ".env"
        env_path = cwd_env if cwd_env.exists() else repo_env
    if not env_path.exists():
        return {}
    try:
        st = env_path.stat()
        sig = (int(st.st_mtime_ns), int(st.st_size))
        cached = _DOTENV_CACHE.get(env_path)
        if cached is not None and cached[0] == sig:
            return dict(cached[1])
    except OSError:
        sig = (-1, -1)

    parsed: dict[str, str] = {}
    for line in env_path.read_text(encoding="utf-8-sig").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, val = stripped.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        parsed[key] = val
    if sig[0] >= 0:
        _DOTENV_CACHE[env_path] = (sig, dict(parsed))
    return parsed


def _load_gcs_key_secrets(dotenv: dict[str, str]) -> tuple[str, ...]:
    """Return sensitive fields (`private_key`, `private_key_id`) from `.gcs-worker-key.json` if present (mtime-cached)."""
    candidates: list[Path] = []
    raw_kp = os.environ.get("GCS_KEY_PATH", "").strip() or dotenv.get("GCS_KEY_PATH", "").strip()
    if raw_kp:
        candidates.append(Path(raw_kp))
    candidates.append(Path.cwd() / ".gcs-worker-key.json")
    candidates.append(_default_repo_root() / ".gcs-worker-key.json")
    for kp in candidates:
        try:
            if not kp.exists() or not kp.is_file():
                continue
            st = kp.stat()
            sig = (int(st.st_mtime_ns), int(st.st_size))
            cached = _GCS_KEY_SECRETS_CACHE.get(kp)
            if cached is not None and cached[0] == sig:
                return cached[1]
            data = json.loads(kp.read_text(encoding="utf-8"))
            secrets: list[str] = []
            if isinstance(data, dict):
                for field_name in ("private_key", "private_key_id"):
                    v = str(data.get(field_name, "") or "").strip()
                    if len(v) >= 6:
                        secrets.append(v)
                        escaped = v.replace("\n", "\\n")
                        if escaped != v:
                            secrets.append(escaped)
            res = tuple(secrets)
            _GCS_KEY_SECRETS_CACHE[kp] = (sig, res)
            return res
        except Exception:
            continue
    return ()


def get_env_value(key: str, env_path: Path | None = None, default: str = "") -> str:
    """Read env var from process environment first, falling back to .env."""
    val = os.environ.get(key)
    if val is not None and val.strip() != "":
        return val.strip()
    return load_dotenv_file(env_path).get(key, default).strip()


def get_author_info(env_path: Path | None = None) -> AuthorInfo:
    name = get_env_value("AUTHOR_NAME", env_path=env_path, default="Unknown Author")
    orcid = get_env_value("AUTHOR_ORCID", env_path=env_path, default="unbekannt")
    return AuthorInfo(name=name, orcid=orcid)


def get_git_commit(repo_root: Path | None = None) -> str:
    env_override = os.environ.get("GAIA_PIPELINE_GIT_COMMIT", "").strip()
    root = (repo_root or Path(__file__).resolve().parent.parent.parent).resolve()
    cwd = str(root)
    try:
        out = subprocess.check_output(
            ["git", "-c", f"safe.directory={cwd}", "rev-parse", "--short=12", "HEAD"],
            cwd=cwd,
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        dirty = subprocess.check_output(
            ["git", "-c", f"safe.directory={cwd}", "status", "--porcelain"],
            cwd=cwd,
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return f"{out}-dirty" if dirty else out
    except Exception:
        return env_override if env_override else "unversioned"


def gaia_fov_from_transit_id(transit_id: int) -> int | None:
    """
    Extract Gaia Field-of-View (1=Preceding, 2=Following) from a real 64-bit Gaia `transit_id`.
    Official ESA DPAC bit layout: `(transit_id >> 15) & 0x03` -> 0 (Preceding/FoV1) or 1 (Following/FoV2).
    Returns None for synthetic small integer test IDs (< 2^32).
    """
    tid = int(transit_id)
    if tid < (1 << 32):
        return None
    raw = (tid >> 15) & 0x03
    if raw == 0:
        return 1
    if raw == 1:
        return 2
    return None


def compute_source_tree_sha256(repo_root: Path | None = None) -> str:
    """
    Cryptographic SHA-256 digest of all executed Python code under `src/gaia_dipper`
    and `scripts` (CRLF-normalized so Windows, WSL, and Google Colab match bit-for-bit!).
    """
    root = (repo_root or Path(__file__).resolve().parent.parent.parent).resolve()
    h = hashlib.sha256()
    files: list[Path] = []
    for sub in ("src/gaia_dipper", "scripts"):
        p = root / sub
        if p.exists():
            files.extend(sorted(p.rglob("*.py")))
    for fpath in sorted(files):
        rel = str(fpath.relative_to(root)).replace("\\", "/")
        content = fpath.read_bytes().replace(b"\r\n", b"\n")
        h.update(rel.encode("utf-8") + b"\x00" + content + b"\x00")
    return h.hexdigest()


def dr4_datalink_request_spec(retrieval_type: str) -> dict[str, str]:
    """
    Return exact ESA Gaia DR4 DataLink request parameters for a validated retrieval_type.
    Per ESA DR4 DataModel (`dr4#datamodel`), `RESIDUAL_IMAGE` uses `DATAMODEL_STANDARD` / FITS,
    while tabular epoch/mean products use `DATAMODEL_GAIA` / VOTable.
    """
    rt = str(retrieval_type).strip().upper()
    if rt not in DR4_DATALINK_RETRIEVAL_TYPES:
        raise ValueError(
            f"Unknown ESA DR4 DataLink retrieval_type {retrieval_type!r}; "
            f"expected one of {DR4_DATALINK_RETRIEVAL_TYPES}"
        )
    if rt == DR4_DL_RESIDUAL_IMAGE:
        return {
            "data_release": "Gaia DR4",
            "retrieval_type": rt,
            "data_structure": "DATAMODEL_STANDARD",
            "format": "fits",
        }
    return {
        "data_release": "Gaia DR4",
        "retrieval_type": rt,
        "data_structure": "DATAMODEL_GAIA",
        "format": "votable",
    }


def quote_credential_for_url(secret: str) -> str:
    """Percent-encode special characters (e.g. '@', ':', '/', '#', '&') when embedding credentials in URLs."""
    return quote(str(secret), safe="")


def is_dr4_spurious_signal(
    phot_g_scanangle_sig24: float | None,
    astro_scanangle_sig35: float | None = None,
) -> bool:
    """
    Official ESA DR4 `spurious_signal` predicate (`cosmos.esa.int/web/gaia-users/archive/writing-queries`):
      phot_g_scanangle_sig24 > 7.984
      OR (5.469 <= phot_g_scanangle_sig24 <= 7.984
          AND astro_scanangle_sig35 is not None
          AND astro_scanangle_sig35 > 3.715)
    """
    if phot_g_scanangle_sig24 is None or isinstance(phot_g_scanangle_sig24, bool):
        return False
    try:
        sig24 = float(phot_g_scanangle_sig24)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(sig24):
        return False
    if sig24 > 7.984:
        return True
    if 5.469 <= sig24 <= 7.984 and astro_scanangle_sig35 is not None and not isinstance(astro_scanangle_sig35, bool):
        try:
            sig35 = float(astro_scanangle_sig35)
        except (TypeError, ValueError):
            return False
        if math.isfinite(sig35) and sig35 > 3.715:
            return True
    return False


def redact_secrets(text: str, env_path: Path | None = None) -> str:
    """
    Ensure no configured secret values (`.env` or `.gcs-worker-key.json`), Bearer/Token/Basic
    auth headers, URL-embedded passwords, query tokens, or PEM private key material (even truncated)
    appear in logs, reports, or dossiers.
    """
    out = _PEM_PRIVATE_KEY_RE.sub("<REDACTED:PRIVATE_KEY>", text)
    dotenv = load_dotenv_file(env_path)
    for k in SECRET_ENV_KEYS:
        for candidate in (os.environ.get(k, ""), dotenv.get(k, "")):
            secret = candidate.strip()
            if len(secret) >= 6:
                out = out.replace(secret, f"<REDACTED:{k}>")
                quoted = quote_credential_for_url(secret)
                if quoted != secret and len(quoted) >= 6:
                    out = out.replace(quoted, f"<REDACTED:{k}>")
    for gcs_secret in _load_gcs_key_secrets(dotenv):
        out = out.replace(gcs_secret, "<REDACTED:GCS_KEY_SECRET>")
    out = _AUTH_SCHEME_TOKEN_RE.sub(r"\1 <REDACTED:AUTH_TOKEN>", out)
    out = _URL_CREDENTIALS_RE.sub(r"\1<REDACTED:URL_PASS>\3", out)
    out = _QUERY_SECRET_RE.sub(r"\1<REDACTED:QUERY_SECRET>", out)
    return out
