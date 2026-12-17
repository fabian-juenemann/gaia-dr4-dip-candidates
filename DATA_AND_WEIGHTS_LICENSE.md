# Data and Model-Weights Licence

Not every file tracked in this repository or distributed alongside it is covered by Apache-2.0. The table below maps each path to its licence and attribution:

| Path / Artefact | Licence | Notes / Attribution |
| --- | --- | --- |
| `cat1/**/*.py`, `cloud/`, `detector_v21/**/*.py`, `release/`, `tools/`, `examples/`, `tests/`, `verify_release.py`, `.github/`, `requirements-*.txt` | **Apache-2.0** | Original pipeline, tooling, tests, and CI workflows (`LICENSE`). |
| `prompts/neon.txt` | **Apache-2.0** | Shared visual-screening prompt text authored for this release (also included inside `documents_v1.zip` on Zenodo under the record-wide CC BY-NC 4.0 licence; author dual-licensing). |
| `cat1/data/AdditionalErrors*.csv` (4 files: `Bp`, `Gccd`, `Gfov`, `Rp`) | **CC BY-NC 3.0 IGO** | Official ESA Gaia DR4 additional photometric-error calibration tables. Credit: ESA, Gaia DPAC (https://www.cosmos.esa.int/web/gaia-users/license). |
| `cat1/data/ka_eq9_pivots.json` | **CC BY-NC 4.0** | Derived JSON summary of published Gaia DR4 passband pivot wavelengths (consistent with ESA Gaia DR4 CC BY-NC 3.0 IGO terms; Credit: ESA, Gaia DPAC). |
| `detector_v21/v2_dr4_bundle_manifest_calibrated.json`, `v2_1_recal_holdout_metrics.json`, `v2_1_1tile_benchmark.json` | **CC BY-NC 4.0** | Derived metrics and metadata produced on Gaia DR4 epoch photometry (consistent with ESA Gaia DR4 CC BY-NC 3.0 IGO non-commercial terms). |
| `docs/*.md` (4 tracked files: `METHODS.md`, `COLUMNS.md`, `COLUMNS_ADDENDUM.md`, `GLOSSARY.md`) | **CC BY-NC 4.0** | Catalogue documentation tables containing Gaia DR4-derived summary statistics and schema descriptions. (`HIGHLIGHTS.md` and `OVERLAPS_1931_20261216.csv` are not tracked in Git; they are shipped inside `documents_v1.zip` on Zenodo.) |
| Zenodo catalogue release `https://doi.org/10.5281/zenodo.25324447` (concept DOI `https://doi.org/10.5281/zenodo.25324446`) | **CC BY-NC 4.0** | Derived adaptation of ESA Gaia DR4 source data (distributed by ESA under **CC BY-NC 3.0 IGO**, https://creativecommons.org/licenses/by-nc/3.0/igo/). |
| Frozen Detector v2.1 weights `v2_dr4_frozen_bundle_calibrated.pkl` (`603,055,585` bytes; Zenodo & GitHub Release `v1.0.0` asset) | **CC BY-NC 4.0** | Trained on synthetic injections plus Gaia DR4 hard negatives and persists 203,984 public Gaia DR4 split `source_id`s (consistent with ESA Gaia DR4 CC BY-NC 3.0 IGO non-commercial terms). |

**No formal legal review** has been performed. ESA and the Gaia DPAC do not endorse this derived catalogue, its pipeline, or its use. External catalogues (SIMBAD, VSX, ZTF DR24, ATLAS, Kepler, TESS, MPCORB, JPL Horizons, NAIF SPICE) retain their own licences.
