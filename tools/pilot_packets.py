"""Write synthetic token-pilot packets only, with no review roster or key.

Run from the repository root with
python -B -m tools.pilot_packets --count 3 --output-dir NEW_DIRECTORY
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.pilot_packets import main

    raise SystemExit(main())

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np

from cat1 import ai_items
from cat1.config import TIME_SCALE


PILOT_SEED = 20261215
BAND_CENTERS = (16000.0, 8500.0, 12000.0)
TWO_FOV_GAP_D = 106.5 / (60 * 24)


def example(code, scenario, rng):
    """Simulate three marked rotations with all-band, G-only or no dimming."""
    n_rotations = int(rng.integers(61, 72))
    epochs = rng.uniform(1800, 3800, size=n_rotations - 5)
    mark_times = (2203.4, 2463.4, 2983.4)
    rotations = sorted([*epochs, 1800.0, 3800.0, *mark_times])
    marks = {rotations.index(time) for time in mark_times}
    pairs = {*marks, *rng.choice([i for i in range(n_rotations) if i not in marks],
                                 int(rng.integers(17, 33)), replace=False)}
    rows = []
    for rotation, epoch in enumerate(rotations):
        marked = rotation in marks
        angle = rng.uniform(0, 360)
        depth = float(rng.uniform(0.13, 0.24)) if marked and scenario in (0, 1) else 0.0
        fovs = (1, 2) if rotation in pairs else (int(rng.integers(1, 3)),)
        for j, fov in enumerate(fovs):
            photometry = {}
            for band, center in zip(ai_items.BANDS, BAND_CENTERS, strict=True):
                error = float(center * rng.uniform(0.004, 0.012))
                band_depth = depth if band == "g" or scenario == 0 else 0.0
                flux = float(center * (1 - band_depth) + rng.normal(0, error))
                missing = band != "g" and not marked and rng.random() < 0.05
                photometry[f"{band}_flux"] = None if missing else flux
                photometry[f"{band}_flux_error"] = None if missing else error
            rows.append(dict(item_id=code, time_tcb=float(epoch + j * TWO_FOV_GAP_D), fov=fov,
                             scan_angle_deg=float((angle + rng.normal(0, 1.2)) % 360),
                             valid_g=True, marked=marked, **photometry,
                             transit_acq_flags=64 if rng.random() < 0.04 else 0,
                             transit_proc_flags=0, phot_ccd_proc_flags_any=128 if rng.random() < 0.05 else 0))
    rows.sort(key=lambda row: row["time_tcb"])
    for index, row in enumerate(rows):
        row["transit_index"] = index

    time_cluster = [dict(transit_index=row["transit_index"], n_candidates=int(rng.poisson(0.25)))
                    for row in rows if row["marked"]]
    context = dict(g_mag=15.3, bp_rp=0.82, n_valid=len(rows), time_scale=TIME_SCALE, neighbours=[],
                   time_cluster=time_cluster)
    context["missing_reasons"] = ({"transits": ai_items.MISSING_REASONS["transits"][0]}
                                  if any(value is None for row in rows for value in row.values()) else {})
    return rows, context


def build(output, count):
    if count < 1:
        raise ValueError("count must be positive")
    if output.exists() or output.is_symlink():
        raise FileExistsError("output directory must be new")
    output.parent.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(PILOT_SEED)
    codes = set()
    # atomic-publication: output
    with TemporaryDirectory(prefix=".pilot-", dir=output.parent) as stage:
        packets = Path(stage) / "packets"
        packets.mkdir()
        for index in range(count):
            while True:
                code = "".join(rng.choice(ai_items.CODE_ALPHABET, size=8))
                if code not in codes:
                    codes.add(code)
                    break
            rows, context = example(code, index % 3, rng)
            ai_items.write_packet(packets / code, rows, context, ai_items.draw_panel)
        packets.rename(output)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=3, help="Number of synthetic packets to write.")
    parser.add_argument("--output-dir", type=Path, required=True, help="A new directory outside review inputs.")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.output_dir)
    try:
        build(args.output_dir, args.count)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(f"Wrote {args.count} synthetic token-pilot packets.")
