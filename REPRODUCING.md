# Reproducing the Gaia DR4 Dip Candidate Catalogue (v1.0.0)

This guide explains how to reproduce the release tables starting from official ESA Gaia DR4 bulk downloads.

## 1. Prerequisites

- Python 3.12 (Linux / Ubuntu 24.04 recommended; tested with the pinned packages in `requirements-cloud.txt` and `requirements-detector.txt`).
- Storage for ESA Gaia DR4 bulk `EpochPhotometry` (~7.075 TB across 33,470 Parquet files and 1,788 adaptive nested HEALPix regions) plus auxiliary tables (`GaiaSource`, `VariEclipsingBinary`, `NssTwoBodyOrbit`, `RvsTwoBodyOrbit`, `VariClassifierResult`, and epoch astrometry).
- Copy `.env.example` to `.env`, replace `your-gcp-project` / `your-gcs-bucket` with your own private GCP project and bucket, and export them into your shell (`set -a; source .env; set +a`) before running `cloud/` scripts (only `detector_v21` auto-loads `.env`). `cloud/launch.py` imports `PROJECT` and `BUCKET` from `tools/backup_upload.py` (which read `GAIA_GCP_PROJECT` and `GAIA_GCS_BUCKET`) and reads `GAIA_SERVICE_ACCOUNT`. Note: some auxiliary `cloud/*.sh` (including `cloud/rebuild.sh`) and `cat1/`/`tools/` scripts still keep `your-gcp-project` / `your-gcs-bucket` defaults; verify and pass your own values before launching cloud VMs.
- **Env-redacted optional lists:** In this public export, `GAIA_AI_EXCLUDED_LOCAL` (used by `cat1/ai_review.py` to exclude 2 local items during a legacy Table 12 rebuild) and `GAIA_V21_CANARY_IDS` (used by `detector_v21/night_v21_worker.py` as its optional 10-star canary list) default to empty. Leave them empty unless you supply your own comma-separated IDs; with `GAIA_V21_CANARY_IDS` empty, the canary gate is skipped/vacuous, and with `GAIA_AI_EXCLUDED_LOCAL` empty, a legacy Table 12 rebuild would not exclude those 2 legacy items.

## 2. Detector v2.1 upstream screening (optional)

If you want to re-run the upstream ensemble rather than starting from the published 46,337-star run list (`15_runlist_classes_v1.csv` on Zenodo):

1. Install `requirements-detector.txt` in a separate Python 3.12 virtual environment (`scikit-learn==1.6.1`, `torch==2.7.1+cpu`).
2. Download and SHA-256-verify the frozen bundle:
   ```bash
   python detector_v21/download_weights.py --source zenodo
   ```
3. Run `detector_v21/night_v21_worker.py` against staged `EpochPhotometry` tiles (single-tile benchmark: 41,482 eligible stars in 129.9 s on 24 workers; see `detector_v21/v2_1_1tile_benchmark.json`).

## 3. Core artefact tests, calibration, and tier classification

1. Install `requirements-cloud.txt`.
2. Stage the required auxiliary catalogues and SPICE/MPCORB snapshots listed in `docs/METHODS.md` (ESA SPICE `gaia_flp` + `DE440s`, `MPCORB`, AAVSO VSX, and Kepler/TESS/ZTF calibration catalogues for Bin 3).
3. Run `cat1` event extraction, artefact tests 1 to 6, and tier classification (`cloud/rebuild.sh` documents the exact step ordering; check its `your-gcp-project` / `your-gcs-bucket` defaults and export `GAIA_GCP_PROJECT` and `GAIA_GCS_BUCKET` before running via `cloud/launch.py`).
4. Cross-check that the three-rule class totals match `rule_comparison.json` inside `documents_v1.zip` (Zenodo DOI [`10.5281/zenodo.25324447`](https://doi.org/10.5281/zenodo.25324447)).

## 4. Release package assembly and scanning

```bash
python -B release/build_release_cloud.py <IN_DIR> <RUN_OUT_DIR> <FROZEN_CORE_DIR> <OUT_DIR> <PKL_PATH> <PKL_SHA256>
python -I -B release/relscan.py <OUT_DIR>/public <OUT_DIR>/checks/relscan.txt
```

`relscan.py` verifies `SHA256SUMS`, zero em dashes, wording rules, and configured privacy/secret/path patterns. Note: in this public export, `GAIA_PROJECT_TAG`, `GAIA_USER_TAG`, and `GAIA_SURNAME_TAG` default to placeholders (`your-gcp-project`, `example-user`, `example-surname`); set those environment variables to your own private tags when scanning a future release so the scan checks against your actual project/user strings.
