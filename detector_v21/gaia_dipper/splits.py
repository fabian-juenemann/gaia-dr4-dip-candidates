"""
Sky-block disjoint dataset splitting (DEV / VAL / LOCKED_HOLDOUT),
cross-split angular guard-band enforcement, manifest SHA-256 verification,
and one-time consumption audit logging (GOAL.md Section 4).
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

from .config import get_git_commit

SplitName = Literal["dev", "val", "locked_holdout"]
ALL_SPLITS: tuple[SplitName, ...] = ("dev", "val", "locked_holdout")


class SplitIntegrityError(RuntimeError):
    """Raised when a split manifest/file hash or disjointness check fails."""


class SplitAlreadyConsumedError(RuntimeError):
    """Raised when attempting to re-consume VAL or LOCKED_HOLDOUT in violation of GOAL.md."""


@dataclass(frozen=True)
class SplitConfig:
    block_size_deg: float = 0.5
    guard_arcsec: float = 30.0
    seed: int = 20261202
    fractions: tuple[float, float, float] = (1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def radec_to_unit_xyz(ra_deg: np.ndarray, dec_deg: np.ndarray) -> np.ndarray:
    ra = np.deg2rad(np.asarray(ra_deg, dtype=np.float64))
    dec = np.deg2rad(np.asarray(dec_deg, dtype=np.float64))
    cos_dec = np.cos(dec)
    return np.column_stack([cos_dec * np.cos(ra), cos_dec * np.sin(ra), np.sin(dec)])


def compute_sky_block_ids(
    ra_deg: np.ndarray,
    dec_deg: np.ndarray,
    block_size_deg: float = 0.5,
) -> np.ndarray:
    """Assign each (ra, dec) to an approximately equal-area sky block string ID."""
    ra_raw = np.asarray(ra_deg, dtype=np.float64)
    dec_raw = np.asarray(dec_deg, dtype=np.float64)
    if not (np.all(np.isfinite(ra_raw)) and np.all(np.isfinite(dec_raw))):
        raise ValueError("compute_sky_block_ids requires finite ra_deg and dec_deg values")
    ra = np.mod(ra_raw, 360.0)
    dec = np.clip(dec_raw, -90.0, 90.0)
    n_dec_bins = max(1, int(np.ceil(180.0 / block_size_deg)))
    dec_idx = np.minimum(np.floor((dec + 90.0) / block_size_deg).astype(np.int64), n_dec_bins - 1)
    # Use center dec of each band so all points in the band share the same ra grid width
    band_dec_center = (dec_idx + 0.5) * block_size_deg - 90.0
    cos_band = np.maximum(np.cos(np.deg2rad(band_dec_center)), 0.1)
    n_ra_bins = np.maximum(1, np.round((360.0 * cos_band) / block_size_deg).astype(np.int64))
    ra_idx = np.floor((ra / 360.0) * n_ra_bins).astype(np.int64) % n_ra_bins
    return np.array([f"B{d:04d}_{r:04d}" for d, r in zip(dec_idx, ra_idx)], dtype=object)


def assign_block_to_split(
    block_id: str,
    seed: int = 20261202,
    fractions: tuple[float, float, float] = (1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0),
) -> SplitName:
    """Deterministic hash-based assignment of a sky block to dev / val / locked_holdout."""
    f_dev, f_val, f_hold = fractions
    total = f_dev + f_val + f_hold
    if not np.isclose(total, 1.0, atol=1e-6):
        raise ValueError(f"Split fractions must sum to 1.0, got {fractions}")
    digest = hashlib.sha256(f"{seed}:{block_id}".encode("utf-8")).digest()
    u = int.from_bytes(digest[:8], "big") / float(1 << 64)
    if u < f_dev:
        return "dev"
    if u < f_dev + f_val:
        return "val"
    return "locked_holdout"


def min_cross_split_separation_arcsec(df: pd.DataFrame) -> float:
    """Compute exact minimum angular separation (arcsec) between any two sources in different splits."""
    if len(df) < 2:
        return float("inf")
    xyz = radec_to_unit_xyz(df["ra"].to_numpy(), df["dec"].to_numpy())
    splits = df["split"].to_numpy()
    min_chord = float("inf")
    for s in ALL_SPLITS:
        mask_s = splits == s
        mask_other = ~mask_s
        if not np.any(mask_s) or not np.any(mask_other):
            continue
        tree = cKDTree(xyz[mask_other])
        dists, _ = tree.query(xyz[mask_s], k=1)
        dmin = float(np.min(dists))
        if dmin < min_chord:
            min_chord = dmin
    if not np.isfinite(min_chord):
        return float("inf")
    # Convert 3D unit chord distance c to angular separation: theta = 2 * arcsin(c/2)
    angle_rad = 2.0 * np.arcsin(np.clip(min_chord / 2.0, 0.0, 1.0))
    return float(np.rad2deg(angle_rad) * 3600.0)


def assign_disjoint_sky_splits(
    df: pd.DataFrame,
    cfg: SplitConfig = SplitConfig(),
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Partition sources by disjoint sky blocks into dev/val/locked_holdout,
    quarantining any cross-split neighbor pairs within `cfg.guard_arcsec`.

    Returns:
      (assigned_df, guard_excluded_df)
    """
    required_cols = {"source_id", "ra", "dec"}
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns for splitting: {missing}")

    work = df.copy()
    # Validate finite coordinates before sky-block / KDTree partitioning
    ra_vals = work["ra"].to_numpy(dtype=np.float64)
    dec_vals = work["dec"].to_numpy(dtype=np.float64)
    if not (np.all(np.isfinite(ra_vals)) and np.all(np.isfinite(dec_vals))):
        raise ValueError("Non-finite ra/dec values found in input DataFrame for sky splitting")
    # Enforce lossless string/int64 representation of source_id
    work["source_id"] = work["source_id"].astype(np.int64)
    if "source_id_str" in work.columns:
        if not (work["source_id"].astype(str) == work["source_id_str"].astype(str)).all():
            raise SplitIntegrityError("source_id int64/string precision mismatch before splitting!")
    if work["source_id"].duplicated().any():
        work = work.drop_duplicates(subset=["source_id"], keep="first").reset_index(drop=True)

    work["sky_block"] = compute_sky_block_ids(
        work["ra"].to_numpy(),
        work["dec"].to_numpy(),
        block_size_deg=cfg.block_size_deg,
    )
    unique_blocks = sorted(work["sky_block"].unique())
    block_map = {
        b: assign_block_to_split(b, seed=cfg.seed, fractions=cfg.fractions)
        for b in unique_blocks
    }
    work["split"] = work["sky_block"].map(block_map)

    # Guard-band quarantine: remove any source within guard_arcsec of a source in a different split
    guard_mask = np.zeros(len(work), dtype=bool)
    if cfg.guard_arcsec > 0.0 and len(work) >= 2:
        xyz = radec_to_unit_xyz(work["ra"].to_numpy(), work["dec"].to_numpy())
        guard_rad = np.deg2rad(cfg.guard_arcsec / 3600.0)
        guard_chord = 2.0 * np.sin(guard_rad / 2.0)
        splits_arr = work["split"].to_numpy()
        for s in ALL_SPLITS:
            idx_s = np.where(splits_arr == s)[0]
            idx_other = np.where(splits_arr != s)[0]
            if len(idx_s) == 0 or len(idx_other) == 0:
                continue
            tree = cKDTree(xyz[idx_other])
            dists, _ = tree.query(xyz[idx_s], k=1)
            too_close = dists < guard_chord
            if np.any(too_close):
                guard_mask[idx_s[too_close]] = True

    guard_excluded = work.loc[guard_mask].reset_index(drop=True)
    assigned = work.loc[~guard_mask].reset_index(drop=True)

    # Hard verification checks
    for i, s1 in enumerate(ALL_SPLITS):
        sub1 = assigned[assigned["split"] == s1]
        ids1 = set(sub1["source_id"].tolist())
        blk1 = set(sub1["sky_block"].tolist())
        for s2 in ALL_SPLITS[i + 1 :]:
            sub2 = assigned[assigned["split"] == s2]
            if ids1 & set(sub2["source_id"].tolist()):
                raise SplitIntegrityError(f"source_id overlap between {s1} and {s2}")
            if blk1 & set(sub2["sky_block"].tolist()):
                raise SplitIntegrityError(f"sky_block overlap between {s1} and {s2}")

    actual_min_sep = min_cross_split_separation_arcsec(assigned)
    if cfg.guard_arcsec > 0.0 and actual_min_sep < cfg.guard_arcsec - 1e-6:
        raise SplitIntegrityError(
            f"Guard-band violation: min cross-split separation {actual_min_sep:.3f}\" < {cfg.guard_arcsec}\""
        )

    return assigned, guard_excluded


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_splits_and_manifest(
    assigned_df: pd.DataFrame,
    guard_excluded_df: pd.DataFrame,
    splits_dir: Path,
    cfg: SplitConfig,
    extra_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Write dev/val/locked_holdout parquet files and a tamper-evident manifest.json."""
    splits_dir.mkdir(parents=True, exist_ok=True)
    files_info: dict[str, Any] = {}

    for split_name in ALL_SPLITS:
        sub = assigned_df[assigned_df["split"] == split_name].reset_index(drop=True)
        out_path = splits_dir / f"{split_name}.parquet"
        sub.to_parquet(out_path, index=False)
        cohort_counts = (
            sub["cohort"].value_counts().to_dict() if "cohort" in sub.columns else {}
        )
        files_info[split_name] = {
            "filename": out_path.name,
            "sha256": sha256_file(out_path),
            "n_rows": int(len(sub)),
            "n_sky_blocks": int(sub["sky_block"].nunique()),
            "cohort_counts": {str(k): int(v) for k, v in cohort_counts.items()},
        }

    guard_path = splits_dir / "guard_excluded.parquet"
    guard_excluded_df.to_parquet(guard_path, index=False)

    manifest = {
        "schema_version": 1,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "git_commit": get_git_commit(),
        "split_config": cfg.to_dict(),
        "min_cross_split_separation_arcsec": min_cross_split_separation_arcsec(assigned_df),
        "n_guard_excluded": int(len(guard_excluded_df)),
        "guard_excluded_sha256": sha256_file(guard_path),
        "splits": files_info,
        "extra_metadata": extra_metadata or {},
    }
    manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    manifest_path = splits_dir / "manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    manifest["manifest_sha256"] = hashlib.sha256(manifest_bytes).hexdigest()
    return manifest


def _append_audit_log(splits_dir: Path, record: dict[str, Any]) -> None:
    log_path = splits_dir / "split_access_audit.jsonl"
    with log_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, sort_keys=True) + "\n")


def load_manifest(splits_dir: Path) -> tuple[dict[str, Any], str]:
    manifest_path = splits_dir / "manifest.json"
    if not manifest_path.exists():
        raise SplitIntegrityError(f"Missing manifest: {manifest_path}")
    raw = manifest_path.read_bytes()
    return json.loads(raw.decode("utf-8")), hashlib.sha256(raw).hexdigest()


def verify_split_integrity(
    splits_dir: Path,
    split_name: SplitName,
    expected_manifest_sha256: str | None = None,
) -> tuple[dict[str, Any], str, Path, str]:
    """
    Verify manifest and split parquet SHA-256 WITHOUT consuming the split.
    Call this BEFORE `load_split(..., consume_once=True)` so pre-flight errors
    never burn a one-time VAL or LOCKED_HOLDOUT consumption lock.
    """
    manifest, manifest_sha = load_manifest(splits_dir)
    if expected_manifest_sha256 is not None and manifest_sha != expected_manifest_sha256:
        raise SplitIntegrityError(
            f"Manifest SHA-256 mismatch: expected {expected_manifest_sha256}, got {manifest_sha}"
        )
    if split_name not in manifest["splits"]:
        raise SplitIntegrityError(f"Split '{split_name}' not in manifest")

    info = manifest["splits"][split_name]
    parquet_path = splits_dir / info["filename"]
    if not parquet_path.exists():
        raise SplitIntegrityError(f"Missing split file: {parquet_path}")

    actual_sha = sha256_file(parquet_path)
    if actual_sha != info["sha256"]:
        raise SplitIntegrityError(
            f"SHA-256 mismatch for {split_name}: expected {info['sha256']}, got {actual_sha}"
        )
    return manifest, manifest_sha, parquet_path, actual_sha


def load_split(
    splits_dir: Path,
    split_name: SplitName,
    purpose: str,
    consume_once: bool = False,
    expected_manifest_sha256: str | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """
    Load a split with strict SHA-256 verification and audit logging.
    Protected splits (`val`, `locked_holdout`) ALWAYS enforce `consume_once=True` and
    refuse `consume_once=False` so GOAL.md Section 4 one-time consumption cannot be bypassed.
    """
    if split_name in ("val", "locked_holdout") and not consume_once:
        raise SplitIntegrityError(
            f"Refusing to load protected split '{split_name}' with consume_once=False! "
            "GOAL.md Section 4 mandates strict one-time consumption for VAL and LOCKED_HOLDOUT."
        )

    manifest, manifest_sha, parquet_path, actual_sha = verify_split_integrity(
        splits_dir, split_name, expected_manifest_sha256=expected_manifest_sha256
    )

    if consume_once:
        locks_dir = splits_dir / "locks"
        locks_dir.mkdir(parents=True, exist_ok=True)
        lock_file = locks_dir / f"consumed_{split_name}_{actual_sha[:24]}.lock"
        lock_payload = {
            "split": split_name,
            "file_sha256": actual_sha,
            "manifest_sha256": manifest_sha,
            "purpose": purpose,
            "consumed_utc": datetime.now(timezone.utc).isoformat(),
            "git_commit": get_git_commit(),
        }
        try:
            fd = os.open(str(lock_file), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError as exc:
            prev_text = lock_file.read_text(encoding="utf-8") if lock_file.exists() else "{}"
            raise SplitAlreadyConsumedError(
                f"Split '{split_name}' (data sha256={actual_sha[:16]}) was ALREADY consumed! "
                f"Prior lock: {prev_text}. GOAL.md Section 4 forbids re-consuming VAL or LOCKED_HOLDOUT."
            ) from exc
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(lock_payload, indent=2, sort_keys=True))
            fh.flush()
            os.fsync(fh.fileno())

    _append_audit_log(
        splits_dir,
        {
            "utc": datetime.now(timezone.utc).isoformat(),
            "split": split_name,
            "purpose": purpose,
            "consume_once": consume_once,
            "file_sha256": actual_sha,
            "manifest_sha256": manifest_sha,
            "git_commit": get_git_commit(),
        },
    )

    df = pd.read_parquet(parquet_path)
    if "source_id" in df.columns:
        df["source_id"] = df["source_id"].astype(np.int64)
    return df, {"manifest": manifest, "manifest_sha256": manifest_sha, "file_sha256": actual_sha}
