# The detector of version 1.0

**This program made the first choice of stars. It looked at the brightness curves of 67.5 million stars of Gaia DR4 and marked sudden changes. The list of 46,337 stars came from its hits and some older ones, and later the 18,585 stars of release 2.0.** It is part of version 2.0 too. The files here are unchanged copies from the tag `v1.0.0` of this repository, each at its old place below this folder. One thing was corrected on 24 December 2026: the download address of the trained model, in `detector_v21/download_weights.py` and `detector_v21/README.md`. For version 2.1 an old folder name was changed in the paths of four programs. These folders exist on no computer any more, so the programs do the same as before.

## Where to start

`detector_v21/v2_1_dr4_pipeline_calibrated.py` is the detector. The class `FrozenV2Bundle` holds the trained detector and loads it from a file. `detector_v21/night_v21_worker.py` ran it on one piece of sky after the other. `detector_v21/README.md` explains every file.

| File | Content |
| --- | --- |
| `detector_v21/` | The detector, the program for many pieces of sky, the setting of the alarm limit, two small tests and three files with settings and test results |
| `detector_v21/gaia_dipper/` | Helpers, among them the simpler first detector (`detector.py`) and the rule which stars are measured well enough (`eligibility.py`) |
| `requirements-detector.txt` | The libraries. They differ from those in the main folder, so use an environment of their own, with Python 3.12 |
| `LICENSE`, `NOTICE`, `DATA_AND_WEIGHTS_LICENSE.md` | Apache License 2.0 for the programs, CC BY-NC 4.0 for the three JSON files and the trained weights |
| `SHA256SUMS.txt` | The checksum of every copied file. `sha256sum -c SHA256SUMS.txt` in this folder checks them |

## What it does

A detector learned from invented dips and from quiet real stars what a dip looks like. It is a mix of two methods, decision trees and a small neural network. Its score is no probability. Its alarm limit was set so that only a small share of all stars gives an alarm. It misses many shallow dips.

## What is not here

- **The trained weights**, a file of 603 MB. `detector_v21/download_weights.py` loads it from the public record of version 1.0.0 and checks it.
- **The rest of version 1.0.0**: the tests for false signals, the classes and the tables. They stay under the tag `v1.0.0`. Where these old texts name `cat1/`, `docs/` or `verify_release.py`, look there.
- **Two modules** that the mode `harvest_and_v21` of `night_v21_worker.py` wants, `dza_multitile_harvester` and `gaia_dipper.dr4_invariants`. They are not in version 1.0.0 either, so this mode does not start. The other mode, `replay`, reads curves that were prepared before from a private cloud store. For your own data call the detector from your own program.

We have not run this detector again for version 2.0.

## Mistakes in the old texts

The texts and numbers here are those of version 1.0.0, with their mistakes. `correction.csv` of release 2.0 goes through the 1,914 stars that version 1.0 described and says what stays, what changes and what is withdrawn. The old programs also name folders of a computer that no longer exists.
