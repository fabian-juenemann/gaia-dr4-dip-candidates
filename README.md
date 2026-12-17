# Gaia DR4 Dip Candidate Catalogue Pipeline (`v1.0.0`)

Reproducible analysis, artefact-vetting, detector, and release-assembly pipeline for the **Gaia DR4 dip candidate catalogue, release v1.0.0** (46,337 run-list stars drawn from all 33,470 checksum-verified ESA Gaia DR4 `EpochPhotometry` bulk files across 1,788 adaptive full-sky HEALPix regions, 7.075 TB total).

- **Dataset & weights (Zenodo, v1.0.0):** [`10.5281/zenodo.25324447`](https://doi.org/10.5281/zenodo.25324447) (concept DOI for all versions: [`10.5281/zenodo.25324446`](https://doi.org/10.5281/zenodo.25324446))
- **Interactive 3D documentary (live):** [fabian-juenemann.github.io/when-stars-grow-dark](https://fabian-juenemann.github.io/when-stars-grow-dark/)
- **3D documentary source:** [github.com/fabian-juenemann/when-stars-grow-dark](https://github.com/fabian-juenemann/when-stars-grow-dark)
- **WebGL2 rendering toolkit (Salt Engine):** [github.com/fabian-juenemann/salt-engine](https://github.com/fabian-juenemann/salt-engine)
- **Author:** Fabian Juenemann
- **Licence:** Code **Apache-2.0** (`LICENSE`); derived Gaia DR4 data & Detector v2.1 weights **CC BY-NC 4.0** (`DATA_AND_WEIGHTS_LICENSE.md`).

> **Note on candidates:** Every object in the catalogue is a candidate, not a confirmed astrophysical object. Independent human verification is welcome.

## In plain words

ESA's *Gaia* space telescope measured the brightness of roughly 2.0 billion stars repeatedly over 66 months (July 2014 to January 2020). This repository contains the code used to:

1. Run the **Detector v2.1** ensemble (`detector_v21/`, boosted tabular model + 1D waveform CNN) over Gaia DR4 epoch photometry.
2. Execute six uniform **artefact tests** (`cat1/`) across all 46,337 run-list stars (scan-angle / two-FoV checks, epoch astrometry, nearby-star blends, time-clustering, AF per-CCD coherence, and BP/RP colour).
3. Classify every star under the three recorded tier rules (historical, colour-reported-only, and published individual rule: 610 Tier A complete, 104 Tier A partial, 13,628 Tier B, 27,032 single-event unconfirmed, 4,300 not a dip, 663 unclassified).
4. Cross-match and build the exploratory two-model follow-up tables and release package (`release/`, `prompts/neon.txt`, `docs/`).

## Repository layout

| Folder / File | Purpose |
| --- | --- |
| `cat1/` | Core pipeline: event extraction, artefact tests 1 to 6, tier classification, calibration, three-rule comparison, archival adapters, and Gaia error-model data (`cat1/data/`). |
| `detector_v21/` | Detector v2.1 inference pipeline, cloud tile worker, manifest, recalibration script, minimal `gaia_dipper/` helper package, and checksum-verified weights downloader. |
| `cloud/` | Ephemeral Google Cloud Spot-VM launcher, bootstrap (`startup.sh`), sharded step runners, and rebuild script (primary project/bucket IDs parameterized via env vars and VM metadata; see `REPRODUCING.md` for remaining auxiliary defaults). |
| `release/` | Public release-package builder, privacy/wording/checksum scanner (`relscan.py`), guarded Zenodo uploader (`zupload_zenodo.py`), two-family merger, and offline literature-matching scripts. |
| `tools/` | Supporting verification, backup-manifest, and diagnostic utilities. |
| `prompts/neon.txt` | Shared light-curve visual-screening prompt used by both model families across the 1,914-star exploratory review. |
| `docs/` | Public scientific methods and schema docs (`METHODS.md`, `COLUMNS.md`, `COLUMNS_ADDENDUM.md`, `GLOSSARY.md`). Note: `HIGHLIGHTS.md` and `OVERLAPS_1931_20261216.csv` are shipped inside `documents_v1.zip` on Zenodo. |
| `verify_release.py` | One-command verifier (stdlib-only for `--zenodo-dir`): checks SHA-256 sums and independently recomputes every headline count, Tier A rule parity, Cohen's kappa, cascade, pixel-audit tally, and shortlist zero-leak guard against the Zenodo download. |
| `examples/synthetic_demo/` | Offline smoke test using 6 purely synthetic light curves (0 real Gaia IDs; runs the v1 baseline event detector only, not artefact Test 1). |
| `tests/` | 33 self-contained unit and smoke test **files** (no private campaign logs or cloud credentials required; see transparency note below). |

## Verify the published output in one command

You can independently verify the release in three tiers (zero cloud credentials or API keys required):

### 1. Offline synthetic demo & unit tests (no dataset download, ~75 s)

```bash
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-cloud.txt
python verify_release.py --offline
```

This runs `examples/synthetic_demo/run_demo.py` (6 artificial light curves: flat star, box dip, reddened dip, brightening, two-FoV alternating glitch, single outlier; note that this smoke test runs only the v1 baseline event detector, not artefact Test 1, so the alternating two-FoV glitch is reported as a raw dip by the baseline detector), all 33 self-contained unit test files in `tests/` (including `test_synthetic_demo.py`), and the 2 Detector v2.1 unit test files in `detector_v21/`.

### 2. Verify the downloaded Zenodo `v1.0.0` dataset (stdlib-only, ~15 s)

Download the files from [`https://doi.org/10.5281/zenodo.25324447`](https://doi.org/10.5281/zenodo.25324447) into a folder (no `pip install` needed for this step):

```bash
python verify_release.py --zenodo-dir /path/to/GaiaDR4Zenodo --with-relscan
```

*(Pass `--skip-weights` if you downloaded only the CSVs and documentation without the 603 MB `.pkl` file.)*

This prints a 20-point `PASS`/`FAIL` scorecard checking `SHA256SUMS`, every CSV row/unique-ID count, all six class totals (`610 / 104 / 13,628 / 27,032 / 4,300 / 663`), Table 01/15 parity, the `500/714` Tier A transition & `test4_bin_calibrated` consistency, all 714 Tier A Test 2 and Test 3 `PASSED` outcomes straight from Table 14, two-model agreement (`1,081/1,914`, Cohen's `kappa = 0.342` / `0.414`), the full filtering cascade (`1,914 -> 1,281 -> 1,144 -> 804 -> 435 -> 417 -> 410`), pixel-audit tallies (`217 = 27 + 176 + 14`), shortlist zero-leak guarantees (`0` overlap / binary / SIMBAD leaks), `rule_comparison.json` controls (`14/200` positive, `0/200` negative in Tier A), and `relscan.py` privacy/wording hygiene.

### 3. Verify the frozen Detector v2.1 weights (~603 MB, optional, Linux/Windows)

*(Note: `requirements-detector.txt` pins `torch==2.7.1+cpu`, which ships official CPU wheels for Linux and Windows, not macOS.)*

```bash
python3 -m venv .venv-detector
source .venv-detector/bin/activate
pip install -r requirements-detector.txt
python detector_v21/download_weights.py --source zenodo
python verify_release.py --verify-weights weights/v2_dr4_frozen_bundle_calibrated.pkl
```

*(Transparency note: The internal development suite of 10,790 test **cases** also included campaign-governance, private owner-decision-record, internal-doc-parity, and legacy-archive checks tied to unpublished working logs. Those internal-only checks are excluded from this public clean-history export; all 33 self-contained scientific and plumbing test **files** in `tests/` [including `test_synthetic_demo.py`] plus the 2 Detector v2.1 unit test files are included. Note: `cat1/`, `cloud/`, and `tools/` retain some historical inline code comments referencing unpublished internal decision records and helper modules so the core pipeline remains faithful to the executed release code; zero secrets, credentials, or private candidate lists are included.)*

## Downloading Detector v2.1 weights (~603 MB)

The frozen Detector v2.1 bundle (`v2_dr4_frozen_bundle_calibrated.pkl`, `603,055,585` bytes) is hosted outside Git on Zenodo and as a GitHub Release asset:

```bash
python3 -m venv .venv-detector
source .venv-detector/bin/activate
pip install -r requirements-detector.txt
python detector_v21/download_weights.py --source zenodo
```

See `detector_v21/README.md` for checksum, pickle safety notes, and runtime details.

## Full reproduction from ESA Gaia DR4

See [`REPRODUCING.md`](REPRODUCING.md) and [`docs/METHODS.md`](docs/METHODS.md) for the exact step-by-step path from official ESA Gaia DR4 bulk `EpochPhotometry` Parquet files to the published catalogue.

## Citation and credits

Please see [`CITATION.cff`](CITATION.cff) and [`NOTICE`](NOTICE). This work relies on ESA *Gaia* DR4 data processed by the Gaia DPAC.
