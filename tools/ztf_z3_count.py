"""Count ZTF (Chen et al. 2020) eclipsing binaries under literature truth rules.

Streams Table2.txt.zip from our GCS bucket copy, verifies its pinned MD5,
matches eclipsing binary rows to our GaiaSource bucket copy with per-file
checkpoints, and counts survivors across Q1 Gaia G bands through ESA
VariEclipsingBinary membership and period agreement. Counts only.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.ztf_z3_count import main

    raise SystemExit(main())

import argparse
import ast
import base64
from bisect import bisect_left
from collections import Counter, defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait as wait_futures
from dataclasses import dataclass, field
import hashlib
import io
import json
import math
import multiprocessing
import os
from pathlib import Path
import re
import resource
import stat
import subprocess
import sys
import tempfile
import threading
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from cat1 import fetch_bucket
from cat1.archival.schema import GAIA_OFFSET_JD
from cat1.calibration import literature_truth
from cat1.calibration.literature_adapters import Eclipse, period_ratio
from cat1.fetch_esa_full import gcs_missing
from cat1.snapshot_catalogues import (
    SURVEYS,
    ZTF_CHEN_2020_TYPES,
    ZTF_MAX_UNZIPPED_BYTES,
    ZTF_TABLE2_COLUMNS,
    iter_ztf_table2_rows,
)
from tools.backup_manifest import check_output_name, exclusion, is_link
from tools.backup_upload import (
    CREATE_ONLY,
    PROJECT,
    gcloud,
    release_prefix,
    storage_command,
    upload_stream,
)


BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
ESA_STAGING = f"{BUCKET}/v1_release/esa_full_staging"
ZTF_URI = f"gs://{BUCKET}/v1_release/archival/ztf/zenodo3886372/Table2.txt.zip"
ZTF_SURVEY = SURVEYS["ztf_periodic_chen_2020"]
ZTF_EXPECTED_MD5 = ZTF_SURVEY.files[0].md5
ZTF_EXPECTED_ROWS = ZTF_SURVEY.rows
ZTF_EXPECTED_COLUMNS = len(ZTF_TABLE2_COLUMNS)
ZTF_REQUIRED_HEADER_LABELS = tuple(label for _, _, label in ZTF_TABLE2_COLUMNS)

# 11 main periodic variable class tokens used in Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2,
# Table 3 / Zenodo 3886372 Table2.txt; verbatim quotes archived in research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md).
ALL_CHEN_TYPES = ZTF_CHEN_2020_TYPES
# Selected eclipsing binary classes in Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, Sect. 4 Table 1 & Sect. 5.2);
# see VALUE_PROVENANCE["EB_TYPES"] and EB_TYPE_PROVENANCE for opened primary verbatim quotes.
EB_TYPES = ("EA", "EW")
EB_TYPE_PROVENANCE = {
    "selected_types": list(EB_TYPES),
    "all_catalog_types": sorted(ALL_CHEN_TYPES),
    "primary_paper_opened": {
        "source": "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex)",
        "url": "https://arxiv.org/src/2005.08662",
        "opened_date": "2026-12-08",
        "archive_sha256": "931f6513e4b2f4bd2bd7512d7b715cae6c20c366e5fef07ca3405d629485cc0b",
        "tex_sha256": "0fafb8207741e44e1e94bd4077cf0402ef2f07b03a23e548759f795358c5c051",
        "quotes_record": "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md",
    },
    "table_header_source": (
        "Zenodo 3886372 Table2.txt pinned excerpt research/ztf_table2_header_excerpt_20261208.txt "
        "(line 29: '204-211 A8     ---     Type    Variable type', SHA-256 "
        "53a0b35e0dc983638288c6f6d4684a38afdd09767877a8189e36e3389c026667)"
    ),
    "literature_source": (
        "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, opened 2026-12-08; "
        "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md): "
        "Sect. 4 lines 429-460 & Table 1 lines 621-630: 'Eclipsing binaries can be divided into EW, "
        "semi-detached (EB), and detached (EA) types according to the degree by which they fill their "
        "Roche lobes.' 'We refitted the LCs of our sample of eclipsing binaries using their full periods.' "
        "'We also adopted R_41 = a_4/a_2 = 0.43 (see Figure pr21) as additional boundary' "
        "(Table 1 verbatim: Eclipsing binary: R^2 > 0.4, Amp. > 0.08, FAP < 0.001; "
        "EW: a_4 <= a_2(a_2 + 0.125) or a_2(a_2 + 0.125) < a_4 < a_2(a_2 + 0.375), a_4/a_2 <= 0.43; "
        "EA: a_4 >= a_2(a_2 + 0.375) or a_2(a_2 + 0.125) < a_4 < a_2(a_2 + 0.375), a_4/a_2 > 0.43); "
        "Sect. 5.2 lines 799-804: 'In this paper, we classify all eclipsing binaries into EW and EA types. "
        "Contamination by non-binaries is only 1%.'"
    ),
    "purity_disclosure": {
        "EW_purity_pct": 95.6,
        "EA_purity_pct": 84.3,
        "EW_purity_excl_non_binary_pct": 98.7,
        "EA_purity_excl_non_binary_pct": 99.2,
        "EW_period_accuracy_pct": 98.7,
        "EA_period_accuracy_pct": 93.2,
        "EA_period_accuracy_excl_half_full_pct": 98.9,
        "source": (
            "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, opened 2026-12-08), "
            "Sect. 5.2 Table 4 (lines 872-893) and Sect. 5.3 Table 5 (lines 962-981); "
            "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md"
        ),
        "table4_quote": (
            "Table 4 Total sample: EW 95.6% (98.7%), EA 84.3% (99.2%); footnote b: "
            "'The purities in brackets only account for contamination by non-binary variables.'"
        ),
        "table5_quote": (
            "Table 5 Total sample: EW 98.7%, EA 93.2% (98.9%); footnote c: "
            "'The values in brackets do not take into account the full- versus half-period problem.'"
        ),
        "caveat": (
            "Preregistered period rule (0.001 relative, no aliases) is kept unchanged; EA retains "
            "half/full period confusion so true EA systems can fail S4 (conservative)."
        ),
    },
    "reliable_magnitude_range": {
        "cut": "r > 12.5 mag (limit r ~ 20.6 mag; ZTF calibrated to Pan-STARRS1)",
        "source": "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex Sect. 5.4, lines 986-989)",
        "quote": "based on known variables in the ZTF magnitude range deemed reliable (r>12.5 mag)",
    },
    "t0_and_uncertainties": {
        "t0_quote": "Heliocentric Julian Date (HJD) of the minimum T_0",
        "t0_source": "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex Sect. 5, line 722, Table 2)",
        "t0_time_scale_status": "no source found (2026-12-08; research/ztf_z3_nosource_records_20261208.md)",
        "period_scale_convention": (
            "no source found for ZTF HJD time scale (2026-12-08, chosen after seeing DR4 data); "
            "main S4 count keeps cat1/calibration/literature_truth.py TDB_TO_TCB convention and emits "
            "S4 row flips without TDB_TO_TCB under tdb_to_tcb_period_scale_sensitivity"
        ),
        "period_uncertainties_status": "no source found (2026-12-08)",
    },
}

# Q1 calibration G bands (owner answer 07_v1_release/research/owner_answer_20261207_q1_z2b_ka1_ka4.txt,
# recorded in AGENTS.md line 201, chosen after seeing candidate data; G=13 and G=16 also match
# Riello et al. 2021 Sect. 4.6 window class boundaries).
Q1_EDGES = (10.0, 13.0, 15.0, 16.0, 17.0)
Q1_LABELS = ("<=10", "10-13", "13-15", "15-16", "16-17", ">17")
BAND_COLUMNS = (*Q1_LABELS, "missing")

# Rule 28: ZTF coordinate epoch has no documented source in the opened Chen et al. (2020) or Zenodo
# 3886372 records (Table 2 states equinox J2000 only; observations span ZTF DR2 2018-03 to 2019-06).
# Default 2000.0 and required sensitivity epochs (2000.0, 2019.0) are chosen after seeing DR4 data.
DEFAULT_TARGET_EPOCH = 2000.0
SENSITIVITY_TARGET_EPOCHS = (2000.0, 2019.0)
TARGET_EPOCH_PROVENANCE = {
    "status": "no source found",
    "search_date": "2026-12-07",
    "choice_timing": "chosen after seeing DR4 data",
    "default_target_epoch": DEFAULT_TARGET_EPOCH,
    "sensitivity_target_epochs": list(SENSITIVITY_TARGET_EPOCHS),
    "sources_tried": [
        (
            "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662), Sect. 2, Sect. 5, Table 2 "
            "(via ztf_chen2020_sources_20261207.md:12, quote: 'position (J2000 R.A. and Dec.)', equinox only; "
            "data ZTF DR2 2018-03 to 2019-06)"
        ),
        "Zenodo record 3886372 Table2.txt header and record.json (J2000 equinox only; no coordinate epoch stated)",
    ],
    "summary": (
        "no source found (searched 2026-12-07 in Chen et al. 2020 ApJS 249, 18 Sect. 2/5/Table 2 and "
        "Zenodo 3886372 Table2.txt/record.json; J2000 is equinox, not epoch): default target_epoch=2000.0 "
        "and required sensitivity epochs (2000.0, 2019.0) chosen after seeing DR4 data."
    ),
}

# Rule 28: missing-magnitude sentinel (0.000 / <= 0.0) is not documented in Table 2 header;
# chosen after seeing DR4 data (and ZTF Table2.txt rows where unmeasured single-band mags carry 0.000,
# outside the cited reliable range r > 12.5 mag).
ZTF_MISSING_MAG_SENTINEL = 0.0
# Rule 28: S0 reporting band (ZTF rmag); no preregistered S0 band rule in docs/LITERATURE_TRUTH.md,
# chosen after seeing DR4 data; Chen et al. (2020) Sect. 5.4 quotes "magnitude range deemed reliable (r>12.5 mag)".
S0_MAG_BAND = "rmag"
# Rule 28: IEEE-754 float64 rounding pad (~206 microarcseconds: 1e-9 rad * 206264.806 arcsec/rad * 1e6 uas/arcsec)
# for 3D Cartesian bounding-box prefilter; exact cKDTree.query_ball_point enforces the true angular chord.
# No upstream source; chosen after seeing DR4 data.
BBOX_CHORD_PAD = 1e-9
# Measured DR4 GaiaSource bulk archive file count and VariEclipsingBinary row count from durable z2b record
# (research/z2b_20261207_out.txt lines 5, 20, 21; SHA-256 5a908fd87b1ac3340767e5f0a3a2d7d47fb348e5027bf22b30618a2300c207bb);
# independently reconciled against verified staged Archive indexes via cat1.fetch_bucket.Archive at runtime.
PINNED_GAIA_SOURCE_FILE_COUNT = 2_813
PINNED_VEB_ROW_COUNT = 2_392_500
# Rule 28 (r317 M-B): ZTF HJD time scale has no documented source in Chen et al. (2020) or Zenodo 3886372
# (dated no-source record: research/ztf_z3_nosource_records_20261208.md). Main S4 count keeps the reference
# cat1/calibration/literature_truth.py TDB_TO_TCB convention (chosen after seeing DR4 data) by calling
# literature_truth.select directly, and emits sensitivity counts for rows whose S4 outcome flips without it.
TDB_TO_TCB_PERIOD_FACTOR = literature_truth.TDB_TO_TCB
# Rule 28: engineering I/O byte caps (no upstream source; chosen after seeing DR4 data).
ESA_MANIFEST_MAX_BYTES = fetch_bucket.MAX_INDEX
CHECKPOINT_MAX_BYTES = 64 * 1024 * 1024
STDERR_CAPTURE_MAX_BYTES = 1_048_576
# Rule 28 / Rule 26 (r317 M-C): default worker counts have no source yet (dated no-source record:
# research/ztf_z3_nosource_records_20261208.md); chosen, to be replaced by the probe measurement (rule 26).
DEFAULT_WORKERS = 8
DEFAULT_VEB_WORKERS = 16
# Rule 28 / Rule 26: measured on 16-vCPU cloud box (2026-12-08) across both unbatched Archive.verify
# on staged GaiaSource (0.21 files/s at 1 worker [n=4], 1.40/s at 8 [n=32], peak 1.69/s at 16 [n=32],
# 1.26/s at 24 [n=48], 1.35/s at 32 [n=64]) and batched metadata reads on n=1,024 staged
# VariEclipsingBinary receipts at batch=64 (84.8/s at 8 [n=1,024], 111.2/s at 12 [n=1,024],
# 183.3/s at 16 [n=1,024], peak RSS 322.9 MiB).
DEFAULT_INVENTORY_WORKERS = 16
MAX_INVENTORY_WORKERS = 64
INVENTORY_CAT_BATCH_SIZE = 64
INVENTORY_CHECKPOINT_FILES = 256
INVENTORY_CHECKPOINT_SECONDS = 30.0
INVENTORY_PROGRESS_INTERVAL_SECONDS = 60.0
INVENTORY_WAIT_MIN_SECONDS = 0.01
# Rule 28: Google Cloud CLI 594.0.1 storage/process_count and storage/thread_count
# (env CLOUDSDK_STORAGE_PROCESS_COUNT / CLOUDSDK_STORAGE_THREAD_COUNT) force sequential
# execution inside each batched `gcloud storage cat` child (also used in cat1/fetch_esa_full.py:523).
CLOUDSDK_STORAGE_PROCESS_COUNT = "1"
CLOUDSDK_STORAGE_THREAD_COUNT = "1"
INVENTORY_PART_SCHEMA_VERSION = 1
_INVENTORY_PART_RE = re.compile(r"^part_([0-9]{4,})_(?:([0-9a-f]{16})_)?([0-9a-f]{16})\.json$")
_INVENTORY_PART_KEYS = frozenset({"schema_version", "part_index", "config", "entries"})
_INVENTORY_PIN_KEYS = frozenset({"mode", "generation", "md5", "bytes"})
# Rule 28: operational cloud-box local scratch cache directory (durable checkpoints live in GCS).
DEFAULT_CHECKPOINT_DIR = Path("/work/tmp/ztfprobe1")

VALUE_PROVENANCE = {
    "DEFAULT_TARGET_EPOCH": {
        "value": DEFAULT_TARGET_EPOCH,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": TARGET_EPOCH_PROVENANCE["sources_tried"],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "J2000 in Table 2 is equinox, not epoch; required sensitivity epochs (2000.0, 2019.0) are always evaluated.",
    },
    "SENSITIVITY_TARGET_EPOCHS": {
        "value": list(SENSITIVITY_TARGET_EPOCHS),
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": TARGET_EPOCH_PROVENANCE["sources_tried"],
        "choice_timing": "chosen after seeing DR4 data",
        "note": (
            "2000.0 (J2000/z2b baseline) and 2019.0 (sensitivity epoch proposed in ztf_chen2020_sources_20261207.md "
            "within the ZTF DR2 2018-03 to 2019-06 observing span; neither is a documented coordinate epoch)."
        ),
    },
    "EB_TYPES": {
        "value": list(EB_TYPES),
        "status": "cited",
        "source": (
            "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, opened 2026-12-08; "
            "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md)"
        ),
        "section": "Sect. 4 Table 1 (lines 621-630) and Sect. 5.2 (lines 799-800)",
        "quote": (
            "In this paper, we classify all eclipsing binaries into EW and EA types. "
            "Table 1: Eclipsing binary: R^2 > 0.4, Amp. > 0.08, FAP < 0.001; "
            "EW: a_4 <= a_2(a_2 + 0.125) or a_2(a_2 + 0.125) < a_4 < a_2(a_2 + 0.375), a_4/a_2 <= 0.43; "
            "EA: a_4 >= a_2(a_2 + 0.375) or a_2(a_2 + 0.125) < a_4 < a_2(a_2 + 0.375), a_4/a_2 > 0.43."
        ),
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Primary paper opened directly from https://arxiv.org/src/2005.08662 on 2026-12-08.",
    },
    "ALL_CHEN_TYPES": {
        "value": sorted(ALL_CHEN_TYPES),
        "status": "cited",
        "source": (
            "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, opened 2026-12-08; "
            "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md) and Zenodo 3886372 Table2.txt"
        ),
        "section": "Sect. 5.2 Table 3 (lines 850-863) and Table 2",
        "quote": (
            "Table 3 lists all 11 periodic variable classes summing to Total number 781,602: "
            "Cep-I, Cep-II, RRab, RRc, delta Scuti, EW, EA, Mira, SR, RS CVn, BY Dra "
            "(encoded as CEP, CEPII, RR, RRc, DSCT, EW, EA, Mira, SR, RSCVN, BYDra in Table2.txt)."
        ),
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Exact 11 periodic variable class tokens pinned against opened Table 3 and Table2.txt.",
    },
    "ZTF_MISSING_MAG_SENTINEL": {
        "value": ZTF_MISSING_MAG_SENTINEL,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "Chen et al. (2020), ApJS 249, 18, Sect. 2, 5.1, 5.4, Table 2 (via ztf_chen2020_sources_20261207.md)",
            "Zenodo record 3886372 Table2.txt header and record.json",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Values <= 0.0 (including 0.000) treated as missing ('sentinel_le_zero'); Chen 2020 Sect. 5.4 reliable range is r > 12.5 mag.",
    },
    "S0_MAG_BAND": {
        "value": S0_MAG_BAND,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "docs/LITERATURE_TRUTH.md",
            "ztf_chen2020_sources_20261207.md:13 (Chen et al. 2020 Sect. 5.4 quote: 'magnitude range deemed reliable (r>12.5 mag)')",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Used only for S0 reporting before Gaia matching; S1-S4 use Gaia phot_g_mean_mag.",
    },
    "ZTF_MAX_UNZIPPED_BYTES": {
        "value": ZTF_MAX_UNZIPPED_BYTES,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "Zenodo record 3886372 record.json",
            "cat1/snapshot_catalogues.py:24-27",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Defensive decompression safety bound above ~175 MB raw Table2.txt; shared from cat1/snapshot_catalogues.py.",
    },
    "BBOX_CHORD_PAD": {
        "value": BBOX_CHORD_PAD,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "docs/LITERATURE_TRUTH.md",
            "cat1/fetch_bucket.py:222",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": (
            "Float64 rounding margin (~206 microarcseconds: 1e-9 rad * 206264.806 arcsec/rad * 1e6 uas/arcsec = 206.3 uas) "
            "for 3D AABB prefilter; exact cKDTree applies the true chord."
        ),
    },
    "ZTF_EXPECTED_COLUMNS": {
        "value": ZTF_EXPECTED_COLUMNS,
        "status": "cited",
        "source": (
            "Zenodo 3886372 Table2.txt CDS ReadMe header lines 5-31 "
            "(research/ztf_table2_header_excerpt_20261208.txt, SHA-256 "
            "53a0b35e0dc983638288c6f6d4684a38afdd09767877a8189e36e3389c026667) and archived "
            "full-file layout measurement research/ztf_table2_layout_20261208.md (SHA-256 "
            "e7410c186a535107fadcaf38411f55db662c1c505fd5cf75c855256ce2b09c6a)"
        ),
        "section": (
            "Table2.txt header lines 5-31 (CDS ReadMe) and "
            "research/ztf_table2_layout_20261208.md (Verbatim Output)"
        ),
        "quote": "1- 22 A22 --- ID ... 204-211 A8 --- Type ... 219-223 F5.3 mag Delta_min_r",
        "note": (
            "Derived from len(cat1.snapshot_catalogues.ZTF_TABLE2_COLUMNS); full-file token, "
            "line-length, separator-overflow, and 27-column CDS validation counts are archived "
            "in research/ztf_table2_layout_20261208.md."
        ),
    },
    "Q1_EDGES": {
        "value": list(Q1_EDGES),
        "status": "cited",
        "source": "07_v1_release/research/owner_answer_20261207_q1_z2b_ka1_ka4.txt (recorded in AGENTS.md line 201)",
        "section": "AGENTS.md Checked facts and decisions (2026-12-07)",
        "quote": (
            "Calibration G bins (Q1, owner_answer_20261207_q1_z2b_ka1_ka4.txt, chosen after seeing candidate data): "
            "10-13, 13-15, 15-16, 16-17; G <= 10 and G > 17 fail closed as NOT_CALIBRATED."
        ),
        "choice_timing": "chosen after seeing DR4 data",
    },
    "PINNED_GAIA_SOURCE_FILE_COUNT": {
        "value": PINNED_GAIA_SOURCE_FILE_COUNT,
        "status": "cited",
        "source": (
            "Durable z2b full-sky measurement log research/z2b_20261207_out.txt "
            "(SHA-256 5a908fd87b1ac3340767e5f0a3a2d7d47fb348e5027bf22b30618a2300c207bb) and script "
            "research/z2b_20261207_x.py (SHA-256 23bbe3a51582e7b3011014f805722b1286c39ec2d52318c710619ad77afa3307; "
            "2026-12-07 11:36:56Z-11:45:38Z)"
        ),
        "section": "research/z2b_20261207_out.txt lines 5 and 20",
        "quote": "gaiasource files 2813; scanned 2813 files 2000033276 rows",
        "note": (
            "Measured from your-gcs-bucket/v1_release/esa_full_staging/GaiaSource/data and independently "
            "reconciled at cloud runtime against verified staged GaiaSource/_index via cat1.fetch_bucket.Archive."
        ),
    },
    "PINNED_VEB_ROW_COUNT": {
        "value": PINNED_VEB_ROW_COUNT,
        "status": "cited",
        "source": (
            "Durable z2b full-sky measurement log research/z2b_20261207_out.txt "
            "(SHA-256 5a908fd87b1ac3340767e5f0a3a2d7d47fb348e5027bf22b30618a2300c207bb) and script "
            "research/z2b_20261207_x.py (SHA-256 23bbe3a51582e7b3011014f805722b1286c39ec2d52318c710619ad77afa3307; "
            "2026-12-07 11:36:56Z-11:45:38Z)"
        ),
        "section": "research/z2b_20261207_out.txt line 21",
        "quote": "veb rows 2392500",
        "note": (
            "Measured from your-gcs-bucket/v1_release/esa_full_staging/VariEclipsingBinary/data; "
            "enforced by default in cloud mode alongside the verified staged VariEclipsingBinary/_index."
        ),
    },
    "ESA_MANIFEST_MAX_BYTES": {
        "value": ESA_MANIFEST_MAX_BYTES,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "cat1/fetch_bucket.py:50 (shared MAX_INDEX = 16_000_000 engineering cap)",
            "docs/esa_full_probe_20261205.json:39 (measured EpochPhotometry index_bytes = 6,127,706)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Shared engineering byte cap imported from cat1.fetch_bucket.MAX_INDEX for ESA index and listing reads.",
    },
    "CHECKPOINT_MAX_BYTES": {
        "value": CHECKPOINT_MAX_BYTES,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "cat1/fetch_bucket.py:50-53",
            "tools/ztf_z3_count.py (per-shard JSON checkpoint schema)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Defensive engineering byte cap on reading a single local or remote per-shard checkpoint JSON.",
    },
    "STDERR_CAPTURE_MAX_BYTES": {
        "value": STDERR_CAPTURE_MAX_BYTES,
        "status": "no source found",
        "search_date": "2026-12-07",
        "sources_tried": [
            "tools/ztf_z3_count.py (gcloud storage subprocess pipe draining)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Defensive engineering cap on retained stderr diagnostic bytes while continuing to drain child stderr to EOF.",
    },
    "TDB_TO_TCB_PERIOD_FACTOR": {
        "value": TDB_TO_TCB_PERIOD_FACTOR,
        "status": "no source found",
        "search_date": "2026-12-08",
        "sources_tried": [
            (
                "Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, ztf2_vari.tex, Sect. 5 line 722 and Table 2; "
                "research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md: states HJD only, no UTC/TT/TDB time scale)"
            ),
            (
                "Zenodo record 3886372 Table2.txt header excerpt "
                "(research/ztf_table2_header_excerpt_20261208.txt line 16: 'HJD of Minimum', no time scale)"
            ),
            "cat1/calibration/literature_truth.py:46,418 (applies TDB_TO_TCB unconditionally in select())",
            "research/ztf_z3_nosource_records_20261208.md (dated no-source record)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": (
            "ZTF HJD time scale has no source; main S4 keeps the reference cat1/calibration/literature_truth.py "
            "TDB_TO_TCB convention via literature_truth.select, and tdb_to_tcb_period_scale_sensitivity reports "
            "exact S4 row flips without the factor."
        ),
    },
    "DEFAULT_WORKERS": {
        "value": DEFAULT_WORKERS,
        "status": "no source found",
        "search_date": "2026-12-08",
        "sources_tried": [
            "AGENTS.md rule 26 (requires worker count from measured probe CPU/RAM load)",
            "research/z2b_20261207_out.txt (Kepler/TESS z2b run, not a ZTF Z3 probe)",
            "research/ztf_z3_nosource_records_20261208.md (dated no-source record)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "chosen, to be replaced by the probe measurement (rule 26)",
    },
    "DEFAULT_VEB_WORKERS": {
        "value": DEFAULT_VEB_WORKERS,
        "status": "no source found",
        "search_date": "2026-12-08",
        "sources_tried": [
            "AGENTS.md rule 26 (requires worker count from measured probe CPU/RAM load)",
            "research/z2b_20261207_out.txt (Kepler/TESS z2b run, not a ZTF Z3 probe)",
            "research/ztf_z3_nosource_records_20261208.md (dated no-source record)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "chosen, to be replaced by the probe measurement (rule 26)",
    },
    "DEFAULT_CHECKPOINT_DIR": {
        "value": str(DEFAULT_CHECKPOINT_DIR),
        "status": "no source found",
        "search_date": "2026-12-08",
        "sources_tried": [
            "AGENTS.md rule 22 (durable checkpoints in create-only GCS bucket objects; no mandated local scratch path)",
            "research/ztf_z3_nosource_records_20261208.md (dated no-source record)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Operational local cache path on cloud box; durable checkpoints live in GCS under --checkpoint-gcs-prefix.",
    },
    "DEFAULT_INVENTORY_WORKERS": {
        "value": DEFAULT_INVENTORY_WORKERS, "status": "no source found", "search_date": "2026-12-08",
        "sources_tried": ["AGENTS.md rule 26/28 (measured on 16-vCPU cloud box 2026-12-08; ztffix4_report.md)"],
        "choice_timing": "chosen after seeing DR4 data (measured on cloud box before setting default)",
        "note": (
            "Measured 2026-12-08 on 16-vCPU box: unbatched GaiaSource Archive.verify peak 1.69 files/s at 16 workers "
            "(n=32; vs 1.40/s at 8 [n=32], 1.26/s at 24 [n=48], 1.35/s at 32 [n=64]) and batched VEB receipts "
            "(batch=64, n=1,024) 183.3 files/s at 16 workers (vs 84.8/s at 8 [n=1,024], 111.2/s at 12 [n=1,024]; RSS 322.9 MiB)."
        ),
    },
    "MAX_INVENTORY_WORKERS": {
        "value": MAX_INVENTORY_WORKERS, "status": "no source found", "search_date": "2026-12-08",
        "sources_tried": [
            "AGENTS.md rule 23/26 (bounded worker pool; no fixed upper cap prescribed)",
            (
                "Google Cloud CLI 594.0.1 googlecloudsdk/command_lib/storage/optimize_parameters_util.py:27-30 "
                "(high-CPU multi-file default MULTI_FILE_HIGH_CPU_PROCESS_COUNT=16 * MULTI_FILE_HIGH_CPU_THREAD_COUNT=4 "
                "= 64 concurrent operations; no hard upper limit specified)"
            ),
            (
                "Python stdlib concurrent.futures.thread.ThreadPoolExecutor.__init__ "
                "(default max_workers = min(32, os.cpu_count() + 4); no hard maximum)"
            ),
            (
                "Linux RLIMIT_NOFILE on cloud box (measured 2026-12-08 via "
                "`ulimit -Sn`, `ulimit -Hn`, and "
                "`/work/venv/bin/python -B -c \"import resource; print(resource.getrlimit(resource.RLIMIT_NOFILE))\"`: "
                "soft=1024, hard=1048576 in the sandboxed build shell; "
                "ulimit -Sn=1048576 in the non-sandboxed cloud-box shell reported in review r363; "
                "no hard worker cap mandated)"
            ),
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": (
            "Defensive upper bound preventing unbounded subprocess creation in inventory pool "
            "(matches gcloud high-CPU multi-file 16x4 concurrency and stays below the sandboxed-shell "
            "soft RLIMIT_NOFILE=1024 as well as the non-sandboxed cloud-box soft limit 1048576; "
            "no upstream mandated cap)."
        ),
    },
    "INVENTORY_CAT_BATCH_SIZE": {
        "value": INVENTORY_CAT_BATCH_SIZE, "status": "no source found", "search_date": "2026-12-08",
        "sources_tried": ["AGENTS.md rule 26/28 (measured on 16-vCPU cloud box 2026-12-08; ztffix4_report.md)"],
        "choice_timing": "chosen after seeing DR4 data (measured on cloud box before setting default)",
        "note": (
            "Measured 2026-12-08 on n=512 staged VEB receipts at 8 workers: "
            "75.7 files/s (batch=32, n=512), 100.9 files/s (batch=64, n=512), 73.0 files/s (batch=128, n=512); "
            "separate sample from the n=1,024 worker sweep where 8 workers at batch=64 gave 84.8 files/s."
        ),
    },
    "INVENTORY_CHECKPOINT_FILES": {
        "value": INVENTORY_CHECKPOINT_FILES, "status": "no source found", "search_date": "2026-12-08",
        "sources_tried": ["AGENTS.md rule 22 (durable continuous checkpoints)"], "choice_timing": "chosen after seeing DR4 data",
        "note": "4x INVENTORY_CAT_BATCH_SIZE (64); ~18 create-only GCS parts across 4,601 staged files.",
    },
    "INVENTORY_CHECKPOINT_SECONDS": {
        "value": INVENTORY_CHECKPOINT_SECONDS, "status": "no source found", "search_date": "2026-12-08",
        "sources_tried": ["AGENTS.md rule 22 (durable continuous checkpoints)"], "choice_timing": "chosen after seeing DR4 data",
        "note": "Half of INVENTORY_PROGRESS_INTERVAL_SECONDS so slow or fallback runs still flush every <= 30 s.",
    },
    "INVENTORY_PROGRESS_INTERVAL_SECONDS": {
        "value": INVENTORY_PROGRESS_INTERVAL_SECONDS, "status": "cited",
        "source": "Task ztffix4 item 3 / AGENTS rule 17", "section": "Required item 3",
        "quote": "Write a progress line to the log at least every 60 s during the inventory phase",
        "choice_timing": "mandated operational interval",
    },
    "INVENTORY_WAIT_MIN_SECONDS": {
        "value": INVENTORY_WAIT_MIN_SECONDS, "status": "no source found", "search_date": "2026-12-08",
        "sources_tried": [
            "Python stdlib concurrent.futures._base.wait (accepts timeout >= 0; timeout <= 0 returns immediately)",
            "AGENTS.md rule 17/22 (progress and checkpoint intervals; no polling floor prescribed)",
        ],
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Positive 10 ms lower clamp on wait_futures timeout when a progress or checkpoint deadline is overdue, avoiding zero/negative busy-spin.",
    },
    "CLOUDSDK_STORAGE_PROCESS_COUNT": {
        "value": CLOUDSDK_STORAGE_PROCESS_COUNT, "status": "cited",
        "source": (
            "Google Cloud CLI 594.0.1 official property documentation "
            "(googlecloudsdk/core/properties/sections/storage.py:330-337 and "
            "googlecloudsdk/core/properties/types.py:602, opened 2026-12-08; "
            "also used in cat1/fetch_esa_full.py:523)"
        ),
        "section": "storage/process_count (env var CLOUDSDK_STORAGE_PROCESS_COUNT)",
        "quote": (
            "The maximum number of processes parallel execution should use. "
            "When process_count and thread_count are both 1, commands use sequential execution."
        ),
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Paired with CLOUDSDK_STORAGE_THREAD_COUNT='1' so batched gcloud storage cat emits objects sequentially in argument order; per-chunk MD5 still fails closed.",
    },
    "CLOUDSDK_STORAGE_THREAD_COUNT": {
        "value": CLOUDSDK_STORAGE_THREAD_COUNT, "status": "cited",
        "source": (
            "Google Cloud CLI 594.0.1 official property documentation "
            "(googlecloudsdk/core/properties/sections/storage.py:372-379 and "
            "googlecloudsdk/core/properties/types.py:602, opened 2026-12-08; "
            "also used in cat1/fetch_esa_full.py:523)"
        ),
        "section": "storage/thread_count (env var CLOUDSDK_STORAGE_THREAD_COUNT)",
        "quote": (
            "The number of threads parallel execution should use per process. "
            "When process_count and thread_count are both 1, commands use sequential execution."
        ),
        "choice_timing": "chosen after seeing DR4 data",
        "note": "Paired with CLOUDSDK_STORAGE_PROCESS_COUNT='1' so batched gcloud storage cat emits objects sequentially in argument order; per-chunk MD5 still fails closed.",
    },
}

NO_ZTF_MAG_WINDOW_MSG = "not applied, no preregistered ZTF window"
CHECKPOINT_SCHEMA_VERSION = 3
GAIA_COLUMNS = ("source_id", "ra", "dec", "ref_epoch", "pmra", "pmdec", "phot_g_mean_mag")
MAS_TO_RAD = math.pi / (180.0 * 3.6e6)
_CHECKPOINT_TOP_KEYS = frozenset({"schema_version", "gaia_path", "config", "metrics", "hits_by_epoch"})

# Worker-process read-only state initialized per Pool worker.
_WORKER_STATE = {}


@dataclass(frozen=True)
class ZtfRow:
    ztf_id: str
    source_id_ztf: int
    ra: float
    dec: float
    period: float
    t0: float
    gmag: float | None
    rmag: float | None
    var_type: str
    gmag_missing_reason: str | None = None
    rmag_missing_reason: str | None = None


@dataclass(frozen=True)
class ZtfCatalog:
    rows: tuple[ZtfRow, ...]
    md5: str
    total_rows: int
    type_counts: dict[str, int]
    missing_gmag: int
    missing_rmag: int
    missing_gmag_reasons: dict[str, int] = field(default_factory=dict)
    missing_rmag_reasons: dict[str, int] = field(default_factory=dict)


def load_policy(proposal_path=literature_truth.PROPOSAL):
    """Read preregistered literature rules from docs/LITERATURE_TRUTH.md."""
    policy, _approval, proposal_sha256 = literature_truth.read_proposal(proposal_path, staging=True)
    return policy, proposal_sha256


def q1_band(mag):
    """Assign a magnitude to a right-closed Q1 G band, or 'missing'."""
    if mag is None or isinstance(mag, (bool, np.bool_)) or not math.isfinite(mag):
        return "missing"
    return Q1_LABELS[bisect_left(Q1_EDGES, float(mag))]


def parse_ztf_mag_with_reason(token):
    """Parse a ZTF Table2 magnitude, preserving the missing reason ('nonfinite' or 'sentinel_le_zero')."""
    value = float(token)
    if not math.isfinite(value):
        return None, "nonfinite"
    if value <= ZTF_MISSING_MAG_SENTINEL:
        return None, "sentinel_le_zero"
    return value, None


def parse_ztf_mag(token):
    """Parse a ZTF Table2 magnitude, treating <= ZTF_MISSING_MAG_SENTINEL (0.000) / non-finite as missing."""
    value, _reason = parse_ztf_mag_with_reason(token)
    return value


def verify_md5(raw_bytes, expected_md5):
    """Return hex MD5 digest and fail closed on mismatch when expected_md5 is set."""
    digest = hashlib.md5(raw_bytes).hexdigest()
    if expected_md5 is not None and digest != expected_md5:
        raise ValueError(f"ZTF Table2.txt.zip MD5 mismatch: expected {expected_md5}, got {digest}")
    return digest


class _GcsCommandError(RuntimeError):
    """Subprocess error from a declared gcloud storage command, carrying uri and captured stderr."""

    def __init__(self, uri, returncode, stderr, *, action="cat"):
        self.uri = uri
        self.returncode = returncode
        self.stderr = stderr
        super().__init__(f"gcloud storage {action} failed (exit {returncode}) for {uri}: {stderr}")


def _drain_stream_bounded(stream, sink, max_capture=STDERR_CAPTURE_MAX_BYTES, chunk_size=65_536):
    """Read a child stream to EOF so pipes never block, keeping up to max_capture bytes."""
    if stream is None:
        return
    try:
        while True:
            chunk = stream.read(chunk_size)
            if not chunk:
                break
            remaining = max_capture - len(sink)
            if remaining > 0:
                sink.extend(chunk[:remaining])
    except (OSError, ValueError):
        pass


def _run_gcloud_stream(cmd, *, uri, max_bytes, action="cat", chunk_size=1 << 20, env=None):
    """Execute a gcloud storage command, draining stderr concurrently and bounding stdout bytes."""
    buf = io.BytesIO()
    hasher = hashlib.md5()
    stderr_buf = bytearray()
    total = 0
    popen_kwargs = {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
    if env is not None:
        popen_kwargs["env"] = env
    with subprocess.Popen(cmd, **popen_kwargs) as proc:
        err_thread = threading.Thread(
            target=_drain_stream_bounded,
            args=(proc.stderr, stderr_buf, STDERR_CAPTURE_MAX_BYTES),
            daemon=True,
        )
        err_thread.start()
        try:
            while True:
                chunk = proc.stdout.read(chunk_size) if proc.stdout is not None else b""
                if not chunk:
                    break
                total += len(chunk)
                if max_bytes is not None and total > max_bytes:
                    raise ValueError(f"GCS object {uri} exceeds size cap of {max_bytes} bytes")
                hasher.update(chunk)
                buf.write(chunk)
        except BaseException:
            if hasattr(proc, "kill") and getattr(proc, "returncode", None) is None:
                proc.kill()
            proc.wait()
            err_thread.join(timeout=5.0)
            raise
        rc = proc.wait()
        err_thread.join(timeout=5.0)
    stderr_text = stderr_buf.decode("utf-8", errors="replace").strip()
    if rc != 0:
        raise _GcsCommandError(uri, rc, stderr_text, action=action)
    return buf.getvalue()


def stream_gcs_bytes(uri, *, project=PROJECT, max_bytes=ZTF_SURVEY.limit, chunk_size=1 << 20, extra_args=()):
    """Stream an object from GCS via gcloud storage cat into a size-bounded hashing buffer.

    Drains stderr concurrently on a helper thread so a noisy child can never deadlock on a full
    pipe, and enforces a hard byte cap while streaming chunks incrementally.
    """
    if project == PROJECT:
        cmd = storage_command(gcloud(), "cat", *extra_args, uri)
    else:
        cmd = [gcloud(), "storage", "cat", *extra_args, uri, f"--project={project}"]
    return _run_gcloud_stream(cmd, uri=uri, max_bytes=max_bytes, action="cat", chunk_size=chunk_size)


def parse_ztf_table2_zip(raw_bytes, *, expected_md5=ZTF_EXPECTED_MD5, expected_rows=ZTF_EXPECTED_ROWS,
                         eb_types=EB_TYPES):
    """Verify MD5 and parse Chen et al. (2020) Table2.txt.zip via the shared header-driven parser."""
    selected = tuple(eb_types)
    unknown_selected = set(selected) - ALL_CHEN_TYPES
    if not selected or unknown_selected:
        raise ValueError(f"Unknown ZTF EB types requested: {sorted(unknown_selected)}")
    md5 = verify_md5(raw_bytes, expected_md5)
    total_rows = 0
    type_counts = Counter()
    rows = []
    seen_ids = set()
    seen_sids = set()
    missing_gmag = 0
    missing_rmag = 0
    missing_gmag_reasons = Counter()
    missing_rmag_reasons = Counter()
    for (lineno, ztf_id, sid_s, ra_s, dec_s, per_s, t0_s, gmag_s, rmag_s,
         var_type) in iter_ztf_table2_rows(io.BytesIO(raw_bytes)):
        try:
            sid_ztf = int(sid_s)
            ra = float(ra_s)
            dec = float(dec_s)
            period = float(per_s)
            t0 = float(t0_s)
            gmag, gmag_reason = parse_ztf_mag_with_reason(gmag_s)
            rmag, rmag_reason = parse_ztf_mag_with_reason(rmag_s)
        except ValueError as exc:
            raise ValueError(f"Non-numeric field in ZTF Table2 at line {lineno}") from exc
        if ztf_id in seen_ids or sid_ztf in seen_sids:
            raise ValueError(f"Duplicate ZTF identifier at line {lineno}: {ztf_id} / {sid_ztf}")
        seen_ids.add(ztf_id)
        seen_sids.add(sid_ztf)
        total_rows += 1
        type_counts[var_type] += 1
        if var_type not in selected:
            continue
        if not (math.isfinite(ra) and math.isfinite(dec) and 0.0 <= ra <= 360.0 and -90.0 <= dec <= 90.0):
            raise ValueError(f"Invalid coordinates in ZTF Table2 at line {lineno}: ({ra}, {dec})")
        if not (math.isfinite(period) and period > 0.0):
            raise ValueError(f"Invalid period in ZTF Table2 at line {lineno}: {period}")
        if not math.isfinite(t0):
            raise ValueError(f"Invalid T_0 in ZTF Table2 at line {lineno}: {t0}")
        if gmag is None:
            missing_gmag += 1
            missing_gmag_reasons[gmag_reason] += 1
        if rmag is None:
            missing_rmag += 1
            missing_rmag_reasons[rmag_reason] += 1
        rows.append(ZtfRow(
            ztf_id=ztf_id,
            source_id_ztf=sid_ztf,
            ra=ra % 360.0,
            dec=dec,
            period=period,
            t0=t0,
            gmag=gmag,
            rmag=rmag,
            var_type=var_type,
            gmag_missing_reason=gmag_reason,
            rmag_missing_reason=rmag_reason,
        ))
    if expected_rows is not None and total_rows != expected_rows:
        raise ValueError(f"ZTF Table2 row count mismatch: expected {expected_rows}, got {total_rows}")
    return ZtfCatalog(
        rows=tuple(rows),
        md5=md5,
        total_rows=total_rows,
        type_counts=dict(sorted(type_counts.items())),
        missing_gmag=missing_gmag,
        missing_rmag=missing_rmag,
        missing_gmag_reasons=dict(sorted(missing_gmag_reasons.items())),
        missing_rmag_reasons=dict(sorted(missing_rmag_reasons.items())),
    )


def unit_vectors(ra_deg, dec_deg):
    """Convert ICRS RA/Dec arrays in degrees to (N, 3) unit vectors."""
    ra_r = np.radians(ra_deg)
    dec_r = np.radians(dec_deg)
    cos_d = np.cos(dec_r)
    return np.stack([cos_d * np.cos(ra_r), cos_d * np.sin(ra_r), np.sin(dec_r)], axis=-1)


def propagate_gaia_unit_vectors(ra, dec, ref_epoch, pmra, pmdec, target_epoch):
    """Propagate Gaia positions on the unit sphere to target_epoch.

    Matches cat1/calibration/literature_truth.py GaiaMatch semantics:
    rows without usable proper motion when ref_epoch != target_epoch stay at
    their static position (known=False) so they can still veto a cone, but
    cannot produce a valid propagated S1 match.
    """
    ra_a = np.asarray(ra, dtype=np.float64)
    dec_a = np.asarray(dec, dtype=np.float64)
    ref_a = np.asarray(ref_epoch, dtype=np.float64)
    pmra_a = np.asarray(pmra, dtype=np.float64)
    pmdec_a = np.asarray(pmdec, dtype=np.float64)

    valid_pos = (
        np.isfinite(ra_a) & np.isfinite(dec_a)
        & (ra_a >= 0.0) & (ra_a < 360.0)
        & (dec_a >= -90.0) & (dec_a <= 90.0)
    )
    if not np.any(valid_pos):
        return valid_pos, np.empty((0, 3), dtype=np.float64), np.empty(0, dtype=bool)

    ra_v = ra_a[valid_pos]
    dec_v = dec_a[valid_pos]
    ref_v = ref_a[valid_pos]
    pmra_v = pmra_a[valid_pos]
    pmdec_v = pmdec_a[valid_pos]

    known = np.isfinite(ref_v) & (
        (ref_v == target_epoch) | (np.isfinite(pmra_v) & np.isfinite(pmdec_v))
    )
    dt = np.where(known, target_epoch - ref_v, 0.0)
    has_motion = known & (dt != 0.0)
    east_rad = np.where(has_motion, pmra_v * dt, 0.0) * MAS_TO_RAD
    north_rad = np.where(has_motion, pmdec_v * dt, 0.0) * MAS_TO_RAD

    ra_r = np.radians(ra_v)
    dec_r = np.radians(dec_v)
    cos_d, sin_d = np.cos(dec_r), np.sin(dec_r)
    cos_a, sin_a = np.cos(ra_r), np.sin(ra_r)
    p = np.stack([cos_d * cos_a, cos_d * sin_a, sin_d], axis=-1)
    e = np.stack([-sin_a, cos_a, np.zeros_like(ra_r)], axis=-1)
    n = np.stack([-sin_d * cos_a, -sin_d * sin_a, cos_d], axis=-1)

    theta = np.hypot(east_rad, north_rad)
    safe_theta = np.where(theta > 0.0, theta, 1.0)
    sinc = np.where(theta > 0.0, np.sin(theta) / safe_theta, 1.0)
    unit = np.cos(theta)[:, None] * p + sinc[:, None] * (east_rad[:, None] * e + north_rad[:, None] * n)
    return valid_pos, unit, known


def _validate_source_id_scalar(val, *, label="source_id"):
    """Validate one scalar Gaia source_id as a positive signed 64-bit integer (no float/bool/unsigned)."""
    if (val is None or isinstance(val, (bool, np.bool_, float, np.floating, np.unsignedinteger))
            or not isinstance(val, (int, np.signedinteger))):
        raise ValueError(f"Invalid {label}: expected positive signed int64, got {val!r} ({type(val).__name__})")
    ival = int(val)
    if ival <= 0 or ival >= 2**63:
        raise ValueError(f"Out-of-range {label}: expected 0 < id < 2**63, got {ival}")
    return ival


def _validate_source_ids(source_id):
    """Validate GaiaSource source_id array as positive signed int64 before any spatial prefilter."""
    sid_arr = np.asarray(source_id)
    if len(sid_arr) == 0:
        if sid_arr.dtype != object and not np.issubdtype(sid_arr.dtype, np.signedinteger):
            raise ValueError(f"GaiaSource source_id must be signed int64, got dtype {sid_arr.dtype}")
        return np.empty(0, dtype=np.int64)
    if sid_arr.dtype == object:
        return np.array(
            [_validate_source_id_scalar(val, label="GaiaSource source_id") for val in sid_arr],
            dtype=np.int64,
        )
    if not np.issubdtype(sid_arr.dtype, np.signedinteger):
        raise ValueError(f"GaiaSource source_id must be signed int64, got dtype {sid_arr.dtype}")
    if np.any(sid_arr <= 0):
        raise ValueError("GaiaSource contains non-positive source_id")
    return sid_arr.astype(np.int64, copy=False)


def _extract_arrow_source_ids(table, *, context):
    """Validate Arrow schema and null count for source_id BEFORE conversion to numpy int64."""
    schema = table.schema
    if schema.names.count("source_id") != 1:
        raise ValueError(f"{context}: expected unique top-level source_id column")
    field_type = schema.field("source_id").type
    if field_type != pa.int64():
        raise ValueError(f"{context}: source_id Arrow type must be int64, got {field_type}")
    col = table.column("source_id")
    if col.null_count != 0:
        raise ValueError(f"{context}: source_id contains {col.null_count} null values")
    arr = col.to_numpy(zero_copy_only=False)
    if arr.dtype != np.int64:
        raise ValueError(f"{context}: source_id converted to unexpected dtype {arr.dtype}")
    if len(arr) and np.any(arr <= 0):
        raise ValueError(f"{context}: source_id contains non-positive values")
    return arr


def _extract_gaia_columns(table, *, context):
    """Validate GaiaSource Arrow schema/nulls before conversion and count missing G-mag reasons."""
    schema = table.schema
    for name in GAIA_COLUMNS:
        if schema.names.count(name) != 1:
            raise ValueError(f"{context}: missing or duplicate GaiaSource column {name!r}")
    sid_arr = _extract_arrow_source_ids(table, context=context)
    float_cols = ("ra", "dec", "ref_epoch", "pmra", "pmdec", "phot_g_mean_mag")
    for name in float_cols:
        ft = schema.field(name).type
        if not pa.types.is_floating(ft):
            raise ValueError(f"{context}: GaiaSource column {name!r} must be floating-point, got {ft}")
    cols = {"source_id": sid_arr}
    for name in float_cols:
        cols[name] = table.column(name).to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    g_col = table.column("phot_g_mean_mag")
    g_is_null = pc.is_null(g_col).to_numpy(zero_copy_only=False).astype(bool, copy=False)
    n_null = int(g_col.null_count)
    n_nonfinite = int(np.sum((~g_is_null) & (~np.isfinite(cols["phot_g_mean_mag"]))))
    return cols, g_is_null, {"null": n_null, "nonfinite": n_nonfinite}


def _match_gaia_chunk_with_reasons(ztf_unit, source_id, ra, dec, ref_epoch, pmra, pmdec, g_mag, *,
                                   target_epoch, radius_arcsec, g_is_null=None):
    """Return all (ztf_index, source_id, g_mag_or_None, propagated_known, g_mag_missing_reason) hits."""
    sid_int = _validate_source_ids(source_id)
    if len(ztf_unit) == 0 or len(sid_int) == 0:
        return []
    valid_pos, gaia_unit, known = propagate_gaia_unit_vectors(ra, dec, ref_epoch, pmra, pmdec, target_epoch)
    if len(gaia_unit) == 0:
        return []

    chord = 2.0 * math.sin(math.radians(radius_arcsec / 3600.0) / 2.0)
    pad = chord + BBOX_CHORD_PAD

    # Exact 3D Cartesian bounding-box prefilter (no RA wraparound or pole edge cases).
    u_min = gaia_unit.min(axis=0) - pad
    u_max = gaia_unit.max(axis=0) + pad
    z_idx = np.flatnonzero(np.all((ztf_unit >= u_min) & (ztf_unit <= u_max), axis=1))
    if len(z_idx) == 0:
        return []

    z_sub = ztf_unit[z_idx]
    z_min = z_sub.min(axis=0) - pad
    z_max = z_sub.max(axis=0) + pad
    u_idx = np.flatnonzero(np.all((gaia_unit >= z_min) & (gaia_unit <= z_max), axis=1))
    if len(u_idx) == 0:
        return []

    sid_v = sid_int[valid_pos]
    g_v = np.asarray(g_mag, dtype=np.float64)[valid_pos]
    null_v = np.asarray(g_is_null, dtype=bool)[valid_pos] if g_is_null is not None else None

    def _g_and_reason(ui):
        if null_v is not None and bool(null_v[ui]):
            return None, "null"
        gv = float(g_v[ui])
        if math.isfinite(gv):
            return gv, None
        return None, "nonfinite"

    hits = []
    if len(z_idx) <= len(u_idx):
        tree = cKDTree(gaia_unit[u_idx])
        for z_pos, neighbours in enumerate(tree.query_ball_point(z_sub, chord)):
            if not neighbours:
                continue
            li = int(z_idx[z_pos])
            for n_pos in neighbours:
                ui = int(u_idx[n_pos])
                g_out, g_reason = _g_and_reason(ui)
                hits.append((li, int(sid_v[ui]), g_out, bool(known[ui]), g_reason))
    else:
        tree = cKDTree(z_sub)
        for u_pos, neighbours in enumerate(tree.query_ball_point(gaia_unit[u_idx], chord)):
            if not neighbours:
                continue
            ui = int(u_idx[u_pos])
            sid_i = int(sid_v[ui])
            g_out, g_reason = _g_and_reason(ui)
            kn = bool(known[ui])
            for n_pos in neighbours:
                hits.append((int(z_idx[n_pos]), sid_i, g_out, kn, g_reason))
    return hits


def match_gaia_chunk(ztf_unit, source_id, ra, dec, ref_epoch, pmra, pmdec, g_mag, *,
                     target_epoch, radius_arcsec):
    """Return all (ztf_index, source_id, g_mag_or_None, propagated_known) hits within radius_arcsec."""
    return [
        (li, sid, g_out, kn)
        for li, sid, g_out, kn, _reason in _match_gaia_chunk_with_reasons(
            ztf_unit, source_id, ra, dec, ref_epoch, pmra, pmdec, g_mag,
            target_epoch=target_epoch, radius_arcsec=radius_arcsec,
        )
    ]


def _config_digest(file_config):
    """Deterministic 16-hex SHA-256 prefix over the canonical JSON-encoded file config."""
    cfg_bytes = json.dumps(file_config, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(cfg_bytes).hexdigest()[:16]


def checkpoint_path_for(checkpoint_dir, gaia_path, file_config):
    """Deterministic local cache path keyed by GaiaSource file path and pinned config digest."""
    stem = Path(gaia_path).stem
    path_digest = hashlib.sha256(str(gaia_path).encode("utf-8")).hexdigest()[:12]
    cfg_digest = _config_digest(file_config)
    return Path(checkpoint_dir) / f"{stem}_{path_digest}_{cfg_digest}.json"


def _reject_nonfinite(token):
    raise ValueError(f"Non-finite JSON constant in checkpoint: {token}")


def _epoch_key(epoch):
    """Canonical string key for a Julian-year target epoch."""
    val = float(epoch)
    if not math.isfinite(val):
        raise ValueError(f"Invalid non-finite target epoch: {epoch!r}")
    return str(val)


def resolve_probe_epochs(target_epoch, sensitivity_epochs=SENSITIVITY_TARGET_EPOCHS):
    """Return (primary_epoch, sensitivity_epochs_tuple, ordered_unique_all_epochs).

    The required sensitivity pair SENSITIVITY_TARGET_EPOCHS (2000.0, 2019.0) is always
    evaluated; any caller-supplied sensitivity_epochs are added after them.
    """
    primary = float(target_epoch)
    if not math.isfinite(primary):
        raise ValueError(f"Invalid target_epoch: {target_epoch!r}")
    sens = list(SENSITIVITY_TARGET_EPOCHS)
    for ep in (sensitivity_epochs if sensitivity_epochs is not None else ()):
        val = float(ep)
        if not math.isfinite(val):
            raise ValueError(f"Invalid sensitivity epoch: {ep!r}")
        if val not in sens:
            sens.append(val)
    all_epochs = [primary]
    for val in sens:
        if val not in all_epochs:
            all_epochs.append(val)
    return primary, tuple(sens), tuple(all_epochs)


def build_target_epoch_provenance(primary_epoch, emitted_sensitivity_epochs=None):
    """Build target-epoch Rule 28 provenance reflecting the actual epochs evaluated and emitted."""
    primary = float(primary_epoch)
    if emitted_sensitivity_epochs is None:
        emitted = []
        emitted_note = f"standalone evaluation at target_epoch={primary:g} (no sensitivity epochs emitted)."
    else:
        emitted = [float(ep) for ep in emitted_sensitivity_epochs]
        emitted_str = ", ".join(f"{ep:.1f}" if ep.is_integer() else f"{ep:g}" for ep in emitted)
        emitted_note = f"primary target_epoch={primary:g}; sensitivity epochs evaluated and emitted: {emitted_str}."
    out = dict(TARGET_EPOCH_PROVENANCE)
    out["primary_target_epoch"] = primary
    out["emitted_sensitivity_epochs"] = emitted
    out["summary"] = (
        "no source found (searched 2026-12-07 in Chen et al. 2020 ApJS 249, 18 Sect. 2/5/Table 2 and "
        "Zenodo 3886372 Table2.txt/record.json; J2000 is equinox, not epoch): default target_epoch=2000.0 "
        "and required sensitivity epochs (2000.0, 2019.0) chosen after seeing DR4 data; "
        + emitted_note
    )
    return out


def _validate_hit_list(hits, context, *, catalog_size=None):
    if not isinstance(hits, list):
        raise ValueError(f"Malformed checkpoint hits in {context}")
    seen_pairs = set()
    for entry in hits:
        if not isinstance(entry, list) or len(entry) != 5:
            raise ValueError(f"Malformed hit record in checkpoint {context}")
        li, sid, g_mag, known, g_reason = entry
        if type(li) is not int or li < 0 or (catalog_size is not None and li >= catalog_size):
            raise ValueError(f"Invalid catalogue index in checkpoint {context}: {li!r}")
        if type(sid) is not int or sid <= 0 or sid >= 2**63:
            raise ValueError(f"Invalid Gaia source_id in checkpoint {context}: {sid!r}")
        if g_mag is None:
            if g_reason not in ("null", "nonfinite"):
                raise ValueError(f"Missing g_mag reason in checkpoint {context}: {g_reason!r}")
        else:
            if isinstance(g_mag, bool) or not isinstance(g_mag, (int, float)) or not math.isfinite(g_mag):
                raise ValueError(f"Invalid g_mag in checkpoint {context}: {g_mag!r}")
            if g_reason is not None:
                raise ValueError(f"Unexpected g_mag missing reason for finite value in checkpoint {context}: {g_reason!r}")
        if type(known) is not bool:
            raise ValueError(f"Invalid known flag in checkpoint {context}: {known!r}")
        pair = (li, sid)
        if pair in seen_pairs:
            raise ValueError(f"Duplicate hit pair {pair} in checkpoint {context}")
        seen_pairs.add(pair)


def read_checkpoint(path, expected_gaia_path, expected_config, *, catalog_size=None):
    """Read and validate an existing per-file checkpoint; fail closed on config or payload mismatch."""
    raw = _read_safe_local_bytes(
        _check_safe_local_path(path, expected_suffixes={".json"}, must_exist=True, label="checkpoint"),
        max_bytes=CHECKPOINT_MAX_BYTES,
    )[0]
    payload = json.loads(raw.decode("utf-8"), parse_constant=_reject_nonfinite)
    return validate_checkpoint_payload(
        payload, expected_gaia_path, expected_config, catalog_size=catalog_size, source=str(path),
    )


def validate_checkpoint_payload(payload, expected_gaia_path, expected_config, *, catalog_size=None, source="<payload>"):
    """Validate a decoded checkpoint payload against expected path, config, counts, and catalogue bounds."""
    if not isinstance(payload, dict):
        raise ValueError(f"Invalid checkpoint object: {source}")
    if set(payload) != _CHECKPOINT_TOP_KEYS:
        raise ValueError(
            f"Unexpected checkpoint keys in {source}: got {sorted(payload)}, expected {sorted(_CHECKPOINT_TOP_KEYS)}"
        )
    if payload.get("schema_version") != CHECKPOINT_SCHEMA_VERSION:
        raise ValueError(f"Unsupported checkpoint schema version in {source}: {payload.get('schema_version')}")
    if payload.get("gaia_path") != str(expected_gaia_path):
        raise ValueError(f"Checkpoint path mismatch in {source}: {payload.get('gaia_path')} != {expected_gaia_path}")
    if payload.get("config") != expected_config:
        raise ValueError(
            f"Checkpoint config mismatch in {source}: existing={payload.get('config')} current={expected_config}"
        )
    metrics = payload.get("metrics")
    hits_by_epoch = payload.get("hits_by_epoch")
    if not isinstance(metrics, dict) or not isinstance(hits_by_epoch, dict):
        raise ValueError(f"Malformed checkpoint metrics/hits in {source}")
    rows_count = metrics.get("rows")
    if type(rows_count) is not int or rows_count < 0:
        raise ValueError(f"Malformed checkpoint metrics.rows in {source}: {rows_count!r}")
    expected_epoch_keys = {_epoch_key(ep) for ep in expected_config["epochs"]}
    if set(hits_by_epoch) != expected_epoch_keys:
        raise ValueError(
            f"Checkpoint epoch keys mismatch in {source}: {sorted(hits_by_epoch)} != {sorted(expected_epoch_keys)}"
        )
    metric_hits_by_epoch = metrics.get("hits_by_epoch")
    if not isinstance(metric_hits_by_epoch, dict) or set(metric_hits_by_epoch) != expected_epoch_keys:
        raise ValueError(f"Checkpoint metrics.hits_by_epoch keys mismatch in {source}")
    resolved_catalog_size = expected_config.get("ztf_eb_rows") if catalog_size is None else catalog_size
    if resolved_catalog_size is not None and (type(resolved_catalog_size) is not int or resolved_catalog_size < 0):
        raise ValueError(f"Invalid catalog_size in checkpoint config for {source}: {resolved_catalog_size!r}")
    for ep_key, ep_hits in hits_by_epoch.items():
        _validate_hit_list(ep_hits, f"{source}[{ep_key}]", catalog_size=resolved_catalog_size)
        declared_len = metric_hits_by_epoch.get(ep_key)
        if type(declared_len) is not int or declared_len != len(ep_hits):
            raise ValueError(
                f"Checkpoint hit count mismatch in {source}[{ep_key}]: declared={declared_len!r} actual={len(ep_hits)}"
            )
    primary_key = _epoch_key(expected_config["target_epoch"])
    if primary_key not in hits_by_epoch:
        raise ValueError(f"Checkpoint missing primary epoch {primary_key} in {source}")
    declared_primary_hits = metrics.get("hits")
    if type(declared_primary_hits) is not int or declared_primary_hits != len(hits_by_epoch[primary_key]):
        raise ValueError(
            f"Checkpoint primary hit count mismatch in {source}: "
            f"declared={declared_primary_hits!r} actual={len(hits_by_epoch[primary_key])}"
        )
    mag_reasons = metrics.get("missing_g_mag_reasons")
    if (not isinstance(mag_reasons, dict) or set(mag_reasons) != {"null", "nonfinite"}
            or any(type(v) is not int or v < 0 for v in mag_reasons.values())):
        raise ValueError(f"Malformed checkpoint missing_g_mag_reasons in {source}: {mag_reasons!r}")
    return payload


def write_json_create_only(path, payload, *, label="out_json"):
    """Validate a local JSON output path and write it atomically create-only (never overwrite)."""
    safe_target = Path(_check_safe_local_path(
        path, expected_suffixes={".json"}, must_exist=False, allow_dir=False, label=label,
    ))
    if safe_target.exists():
        raise FileExistsError(f"Refusing to overwrite existing {label}: {safe_target}")
    safe_target.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: safe_target
    fd, tmp_name = tempfile.mkstemp(prefix=f".{safe_target.name}.", suffix=".tmp", dir=safe_target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, allow_nan=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.link(tmp_name, safe_target)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
    return safe_target


def write_checkpoint_atomic(path, payload):
    """Write JSON checkpoint atomically via temp file and os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: target
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, allow_nan=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def current_peak_rss_mib():
    """Return process high-water RSS in MiB (Linux ru_maxrss is in KiB)."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def current_rss_mib():
    """Return current process VmRSS in MiB from /proc/self/status when available."""
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return current_peak_rss_mib()


def _resolve_repo_module(repo_root, module_name):
    """Resolve a dotted module name to a regular Python file inside repo_root, excluding tests."""
    parts = [p for p in module_name.split(".") if p]
    if not parts or parts[0] == "tests":
        return None, False
    for candidate, is_pkg in (
        (repo_root.joinpath(*parts, "__init__.py"), True),
        (repo_root.joinpath(*parts[:-1], f"{parts[-1]}.py"), False),
    ):
        if candidate.is_file() and not candidate.is_symlink():
            resolved = candidate.resolve()
            if resolved.is_relative_to(repo_root):
                return resolved, is_pkg
    return None, False


# technical: bound in-process stat-validated cache of code_version_files/code_version_sha256 to 8
# repo roots so tests using temporary repo copies never leak unbounded memory; every hit re-lstats
# every closure file and walked directory and falls back to full AST walk on any change, so results
# are always byte-identical to an uncached walk.
_CODE_VERSION_CACHE_MAX = 8
_CODE_VERSION_CACHE = {}
_CODE_VERSION_CACHE_LOCK = threading.Lock()
# technical: cache parsed AST import edges per file content SHA-256 (bounded to 512 entries)
# so repeated repo-copy walks skip ast.parse on unchanged files; pure function of file bytes
# and cannot change any output.
_FILE_IMPORTS_CACHE_MAX = 512
_FILE_IMPORTS_CACHE = {}


def _extract_file_imports(raw_bytes, filename):
    key = hashlib.sha256(raw_bytes).digest()
    with _CODE_VERSION_CACHE_LOCK:
        cached = _FILE_IMPORTS_CACHE.get(key)
    if cached is not None:
        return cached
    tree = ast.parse(raw_bytes.decode("utf-8"), filename=filename)
    direct = []
    from_imports = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                direct.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            names = tuple(alias.name for alias in node.names if alias.name != "*")
            from_imports.append((node.level, node.module or "", names))
    result = (tuple(direct), tuple(from_imports))
    with _CODE_VERSION_CACHE_LOCK:
        if len(_FILE_IMPORTS_CACHE) >= _FILE_IMPORTS_CACHE_MAX and key not in _FILE_IMPORTS_CACHE:
            _FILE_IMPORTS_CACHE.clear()
        _FILE_IMPORTS_CACHE[key] = result
    return result


def _compute_code_version_uncached(root):
    seen_mods = set()
    files = set()
    raw_by_rel = {}
    checked_dirs = set()
    queue = ["tools.ztf_z3_count"]
    while queue:
        mod = queue.pop()
        if mod in seen_mods:
            continue
        seen_mods.add(mod)
        parts = [p for p in mod.split(".") if p]
        if not parts or parts[0] == "tests":
            continue
        for idx in range(1, len(parts)):
            parent = ".".join(parts[:idx])
            if parent not in seen_mods:
                queue.append(parent)
        parent_dir = root.joinpath(*parts[:-1])
        if parent_dir.is_dir():
            checked_dirs.add(parent_dir)
        pkg_dir = root.joinpath(*parts)
        if pkg_dir.is_dir():
            checked_dirs.add(pkg_dir)
        path, is_pkg = _resolve_repo_module(root, mod)
        if path is None:
            continue
        rel = path.relative_to(root).as_posix()
        files.add(rel)
        pkg_parts = parts if is_pkg else parts[:-1]
        raw_bytes = path.read_bytes()
        raw_by_rel[rel] = raw_bytes
        direct, from_imports = _extract_file_imports(raw_bytes, str(path))
        queue.extend(direct)
        for level, mod_name, names in from_imports:
            if level > 0:
                up = level - 1
                if up > len(pkg_parts):
                    continue
                base_parts = pkg_parts[:len(pkg_parts) - up]
                if mod_name:
                    base_parts = base_parts + mod_name.split(".")
                base = ".".join(base_parts)
            else:
                base = mod_name
            if base:
                queue.append(base)
            for name in names:
                cand = f"{base}.{name}" if base else name
                cand_parts = [p for p in cand.split(".") if p]
                if cand_parts:
                    cand_parent = root.joinpath(*cand_parts[:-1])
                    if cand_parent.is_dir():
                        checked_dirs.add(cand_parent)
                if _resolve_repo_module(root, cand)[0] is not None:
                    queue.append(cand)
    if "tools/ztf_z3_count.py" not in files:
        raise ValueError(f"Could not resolve tools/ztf_z3_count.py under {root}")
    ordered = tuple(sorted(files))
    file_stats = []
    hasher = hashlib.sha256()
    for rel in ordered:
        p = root / rel
        st = p.lstat()
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"Non-regular file in code version closure: {rel}")
        file_stats.append((rel, st.st_mtime_ns, st.st_size, st.st_ino))
        raw = raw_by_rel.get(rel)
        if raw is None:
            raw = p.read_bytes()
        hasher.update(rel.encode("utf-8") + b"\0" + str(len(raw)).encode("ascii") + b"\0")
        hasher.update(raw)
    dir_stats = []
    for d in sorted(checked_dirs):
        try:
            st = d.lstat()
        except OSError:
            continue
        dir_stats.append((d, st.st_mtime_ns, st.st_ino))
    return ordered, hasher.hexdigest(), tuple(file_stats), tuple(dir_stats)


def _code_version_cached(root):
    key = str(root)
    with _CODE_VERSION_CACHE_LOCK:
        entry = _CODE_VERSION_CACHE.get(key)
    if entry is not None:
        ordered, digest, file_stats, dir_stats = entry
        valid = True
        try:
            for d, mtime_ns, ino in dir_stats:
                st = d.lstat()
                if st.st_mtime_ns != mtime_ns or st.st_ino != ino:
                    valid = False
                    break
            if valid:
                for rel, mtime_ns, size, ino in file_stats:
                    st = (root / rel).lstat()
                    if (not stat.S_ISREG(st.st_mode) or st.st_mtime_ns != mtime_ns
                            or st.st_size != size or st.st_ino != ino):
                        valid = False
                        break
        except OSError:
            valid = False
        if valid:
            return ordered, digest
    computed = _compute_code_version_uncached(root)
    with _CODE_VERSION_CACHE_LOCK:
        if len(_CODE_VERSION_CACHE) >= _CODE_VERSION_CACHE_MAX and key not in _CODE_VERSION_CACHE:
            _CODE_VERSION_CACHE.clear()
        _CODE_VERSION_CACHE[key] = computed
    return computed[0], computed[1]


def code_version_files(repo_root=None):
    """Return sorted repo-relative paths of every local Python module imported by tools.ztf_z3_count.

    Walks the transitive AST import closure (top-level and function-local imports, plus parent
    package __init__.py files) starting from tools.ztf_z3_count so the verify path
    (cat1/fetch_bucket.py, cat1/fetch_bulk.py, cat1/fetch_esa_full.py, cat1/novelty_store.py,
    tools/backup_upload.py, etc.) and every module it imports are hashed automatically.
    """
    root = (Path(__file__).resolve().parents[1] if repo_root is None else Path(repo_root)).resolve()
    return _code_version_cached(root)[0]


def code_version_files_sha256(repo_root=None):
    """Return deterministic SHA-256 over the sorted repo-relative file list in code_version_files()."""
    files = code_version_files(repo_root=repo_root)
    return hashlib.sha256("\n".join(files).encode("utf-8")).hexdigest()


def code_version_sha256(repo_root=None):
    """Return deterministic SHA-256 over tools/ztf_z3_count.py and its full repo import closure."""
    root = (Path(__file__).resolve().parents[1] if repo_root is None else Path(repo_root)).resolve()
    return _code_version_cached(root)[1]


def _is_forbidden_path_part(part):
    """Return a non-empty reason if a path component matches a forbidden credential or hidden secret path."""
    if part in ("", "/", ".", ".."):
        return None
    if reason := exclusion((part,)):
        return reason
    norm = part.casefold().rstrip(" .")
    if norm.startswith("."):
        return "hidden or credential-like path"
    if not norm.startswith(("tmp", "private-work-")):
        try:
            check_output_name(norm)
        except ValueError as exc:
            if "Excluded member" in str(exc):
                return "credential-like path"
    return None


def _check_parts_safe(parts, original_path):
    for part in parts:
        if reason := _is_forbidden_path_part(part):
            raise ValueError(f"Refusing forbidden {reason}: {original_path}")


def _check_safe_local_path(path, *, expected_suffixes=None, must_exist=True, allow_dir=False, label="input"):
    """Validate a local path BEFORE opening: refuse URIs, credential paths, symlinks, and wrong types."""
    if path is None or isinstance(path, bool):
        raise ValueError(f"Invalid local {label} path: {path!r}")
    raw_str = str(path)
    if not raw_str or raw_str.startswith(("gs://", "http://", "https://", "file://")):
        raise ValueError(f"Expected local filesystem path for {label}, got {raw_str!r}")
    p = Path(path)
    _check_parts_safe(p.parts, raw_str)
    _check_parts_safe(p.absolute().parts, raw_str)
    if expected_suffixes is not None and p.suffix.lower() not in expected_suffixes:
        raise ValueError(
            f"Unexpected file extension for {label} {raw_str!r}: expected one of {sorted(expected_suffixes)}"
        )
    try:
        info = p.lstat()
    except FileNotFoundError as exc:
        if must_exist:
            raise ValueError(f"Local {label} path does not exist: {raw_str}") from exc
        resolved = p.absolute().resolve(strict=False)
        _check_parts_safe(resolved.parts, raw_str)
        return str(resolved)
    if is_link(info):
        raise ValueError(f"Refusing symlink for {label}: {raw_str}")
    if allow_dir:
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"Expected directory for {label}: {raw_str}")
    else:
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Expected regular file for {label}: {raw_str}")
    resolved = p.resolve(strict=True)
    _check_parts_safe(resolved.parts, raw_str)
    return str(resolved)


def _read_safe_local_bytes(canonical_path, *, expected_pin=None, max_bytes=None):
    """Read a validated regular local file without following symlinks and verify any digest/size pin."""
    verified_path = _check_safe_local_path(canonical_path, must_exist=True, allow_dir=False, label="local file")
    before = Path(verified_path).lstat()
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(verified_path, flags)
    try:
        after = os.fstat(fd)
        if not stat.S_ISREG(after.st_mode) or not os.path.samestat(before, after):
            raise ValueError(f"Local input changed while opening: {verified_path}")
        buf = io.BytesIO()
        md5_h = hashlib.md5()
        sha_h = hashlib.sha256()
        total = 0
        with os.fdopen(fd, "rb") as stream:
            fd = None
            while chunk := stream.read(1 << 20):
                total += len(chunk)
                if max_bytes is not None and total > max_bytes:
                    raise ValueError(f"Local file {verified_path} exceeds size cap of {max_bytes} bytes")
                md5_h.update(chunk)
                sha_h.update(chunk)
                buf.write(chunk)
    finally:
        if fd is not None:
            os.close(fd)
    raw = buf.getvalue()
    md5_hex = md5_h.hexdigest()
    sha256_hex = sha_h.hexdigest()
    gen_pin = f"local_sha256:{sha256_hex}"
    if expected_pin is not None:
        if expected_pin.get("bytes") is not None and len(raw) != int(expected_pin["bytes"]):
            raise ValueError(
                f"Local byte size mismatch for {verified_path}: expected {expected_pin['bytes']}, got {len(raw)}"
            )
        if expected_pin.get("md5") is not None and md5_hex != str(expected_pin["md5"]).lower():
            raise ValueError(
                f"Local MD5 digest mismatch for {verified_path}: expected {expected_pin['md5']}, got {md5_hex}"
            )
        if expected_pin.get("sha256") is not None and sha256_hex != str(expected_pin["sha256"]).lower():
            raise ValueError(
                f"Local SHA-256 digest mismatch for {verified_path}: expected {expected_pin['sha256']}, got {sha256_hex}"
            )
        if expected_pin.get("generation") is not None and gen_pin != str(expected_pin["generation"]):
            raise ValueError(
                f"Local generation pin mismatch for {verified_path}: expected {expected_pin['generation']}, got {gen_pin}"
            )
    return raw, md5_hex, sha256_hex, gen_pin


def _local_file_generation_pin(path):
    """Return a deterministic content-based generation pin for a validated local offline parquet file."""
    canonical = _check_safe_local_path(path, expected_suffixes={".parquet"}, must_exist=True, label="GaiaSource")
    _raw, _md5, _sha256, gen = _read_safe_local_bytes(canonical)
    return gen


def _parse_pin_value(val, *, label):
    """Normalize a manifest pin entry (MD5 hex, SHA-256 hex, local_sha256:<hex>, or pin dict)."""
    if isinstance(val, str):
        s = val.strip()
        if re.fullmatch(r"[a-fA-F0-9]{32}", s):
            return {"md5": s.lower()}
        if re.fullmatch(r"[a-fA-F0-9]{64}", s):
            return {"sha256": s.lower()}
        if s.startswith("local_sha256:") and re.fullmatch(r"[a-fA-F0-9]{64}", s.removeprefix("local_sha256:")):
            hex_sha = s.removeprefix("local_sha256:").lower()
            return {"sha256": hex_sha, "generation": f"local_sha256:{hex_sha}"}
        raise ValueError(f"Unsupported digest pin string for {label}: {val!r}")
    if isinstance(val, dict):
        allowed = {"md5", "sha256", "generation", "bytes"}
        extra = set(val) - allowed
        if extra or not val:
            raise ValueError(f"Invalid pin dict keys for {label}: {sorted(val)}")
        pin = {}
        if "md5" in val:
            if not isinstance(val["md5"], str) or not re.fullmatch(r"[a-fA-F0-9]{32}", val["md5"]):
                raise ValueError(f"Invalid MD5 in pin for {label}: {val['md5']!r}")
            pin["md5"] = val["md5"].lower()
        if "sha256" in val:
            if not isinstance(val["sha256"], str) or not re.fullmatch(r"[a-fA-F0-9]{64}", val["sha256"]):
                raise ValueError(f"Invalid SHA-256 in pin for {label}: {val['sha256']!r}")
            pin["sha256"] = val["sha256"].lower()
        if "generation" in val:
            gen_s = str(val["generation"])
            if not gen_s:
                raise ValueError(f"Invalid generation in pin for {label}")
            pin["generation"] = gen_s
        if "bytes" in val:
            if type(val["bytes"]) is not int or val["bytes"] <= 0:
                raise ValueError(f"Invalid byte size in pin for {label}: {val['bytes']!r}")
            pin["bytes"] = val["bytes"]
        return pin
    raise ValueError(f"Invalid manifest pin value for {label}: {val!r}")


def _canonicalize_local_paths(paths, *, expected_suffixes, label):
    """Validate and canonicalize an explicit list of local paths, rejecting any duplicates."""
    if isinstance(paths, (str, bytes, Path)):
        raise ValueError(f"{label} must be a sequence of paths, not a single path")
    seen = set()
    canonical = []
    for raw_p in paths:
        cp = _check_safe_local_path(raw_p, expected_suffixes=expected_suffixes, must_exist=True, label=label)
        if cp in seen:
            raise ValueError(f"Duplicate canonical {label} input path: {cp}")
        seen.add(cp)
        canonical.append(cp)
    return sorted(canonical)


def _canonicalize_local_manifest(manifest, *, expected_suffixes, label):
    """Validate and canonicalize an explicit local manifest (dict of pins or sequence of paths)."""
    pins = {}
    if isinstance(manifest, dict):
        for raw_p, raw_pin in manifest.items():
            cp = _check_safe_local_path(raw_p, expected_suffixes=expected_suffixes, must_exist=True, label=label)
            if cp in pins:
                raise ValueError(f"Duplicate canonical {label} manifest path: {cp}")
            pins[cp] = _parse_pin_value(raw_pin, label=cp)
        return set(pins), pins
    canonical = _canonicalize_local_paths(manifest, expected_suffixes=expected_suffixes, label=f"{label} manifest")
    return set(canonical), pins


def _describe_gcs_object(uri, *, allow_missing=False):
    """Describe one GCS object (or generation-qualified URI) via declared gcloud storage command."""
    cmd = storage_command(gcloud(), "objects", "describe", uri, "--format=json", "--verbosity=error")
    try:
        raw = _run_gcloud_stream(
            cmd, uri=uri, max_bytes=fetch_bucket.MAX_FILE_RECEIPT * 4, action="objects describe",
        )
    except _GcsCommandError as exc:
        if allow_missing and gcs_missing(exc.stderr, uri):
            return None
        raise
    meta = json.loads(raw.decode("utf-8"))
    if not isinstance(meta, dict):
        raise ValueError(f"Expected JSON metadata object from gcloud objects describe for {uri}")
    return meta


def _meta_field(meta, api_name, cli_name):
    if api_name in meta and cli_name in meta and meta[api_name] != meta[cli_name]:
        raise ValueError(f"Conflicting GCS metadata fields {api_name}/{cli_name}")
    return meta.get(api_name, meta.get(cli_name))


def _list_gcs_objects_json(uri, *, allow_missing=False, max_bytes=ESA_MANIFEST_MAX_BYTES):
    """List GCS object metadata under uri via gcloud storage ls --json."""
    try:
        raw = _run_gcloud_stream(storage_command(gcloud(), "ls", "--json", uri), uri=uri, max_bytes=max_bytes, action="ls")
    except _GcsCommandError as exc:
        if allow_missing and gcs_missing(exc.stderr, uri):
            return {}
        raise
    records = json.loads(raw.decode("utf-8")) if raw.strip() else []
    if not isinstance(records, list):
        raise ValueError("Expected JSON array from gcloud storage ls --json")
    objects = {}
    for rec in records:
        if rec.get("type") in {"prefix", "folder", "managed_folder"}:
            continue
        if rec.get("type") != "cloud_object":
            raise ValueError(f"Unexpected gcloud listing resource type: {rec.get('type')!r}")
        meta = rec["metadata"]
        obj_uri = f"gs://{meta['bucket']}/{meta['name']}"
        if obj_uri in objects:
            raise ValueError(f"Duplicate GCS object in listing: {obj_uri}")
        objects[obj_uri] = meta
    return objects


def _list_gcs_inventory_parts(checkpoint_gcs_prefix):
    """Return sorted existing inventory part URIs under checkpoint_gcs_prefix/inventory/."""
    prefix = f"{checkpoint_gcs_prefix}/inventory/"
    return sorted(u for u in _list_gcs_objects_json(prefix, allow_missing=True) if u.startswith(prefix) and u.endswith(".json"))


def _write_bytes_atomic(path, raw_bytes):
    """Write exact bytes atomically via temp file, fsync, and os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: target
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def _serialize_inventory_part(part_index, config, entries):
    payload = {"schema_version": INVENTORY_PART_SCHEMA_VERSION, "part_index": int(part_index),
               "config": config, "entries": dict(sorted(entries.items()))}
    raw = json.dumps(payload, sort_keys=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
    part_sha = hashlib.sha256(raw).hexdigest()[:16]
    code_prefix = str(config["code_sha256"])[:16]
    return f"part_{part_index:04d}_{code_prefix}_{part_sha}.json", part_sha, raw


def validate_inventory_part(raw_bytes, filename, expected_config, entries_by_path, *,
                            selected_set, live_meta=None, source="<part>"):
    """Validate an inventory checkpoint part against digest, config, live index, and live GCS metadata."""
    match = _INVENTORY_PART_RE.fullmatch(filename)
    if not match:
        raise ValueError(f"Invalid inventory part filename in {source}: {filename!r}")
    expected_idx, expected_code_prefix, expected_sha = int(match.group(1)), match.group(2), match.group(3)
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()[:16]
    if actual_sha != expected_sha:
        raise ValueError(f"Inventory part digest mismatch in {source}: expected {expected_sha}, got {actual_sha}")
    if expected_code_prefix is not None and expected_code_prefix != str(expected_config.get("code_sha256", ""))[:16]:
        raise ValueError(f"Inventory part code_sha256 prefix mismatch in {source}")
    payload = json.loads(raw_bytes.decode("utf-8"), parse_constant=_reject_nonfinite)
    if (not isinstance(payload, dict) or set(payload) != _INVENTORY_PART_KEYS
            or type(payload["schema_version"]) is not int or payload["schema_version"] != INVENTORY_PART_SCHEMA_VERSION
            or type(payload["part_index"]) is not int or payload["part_index"] != expected_idx or expected_idx < 1):
        raise ValueError(f"Malformed inventory part header in {source}")
    if payload["config"] != expected_config:
        raise ValueError(f"Inventory part config mismatch in {source}")
    entries = payload["entries"]
    if not isinstance(entries, dict) or not entries:
        raise ValueError(f"Empty or malformed inventory part entries in {source}")
    validated = {}
    for uri, pin in entries.items():
        if uri not in selected_set or uri not in entries_by_path or not isinstance(pin, dict) or set(pin) != _INVENTORY_PIN_KEYS:
            raise ValueError(f"Unexpected or malformed inventory entry {uri!r} in {source}")
        entry, gen = entries_by_path[uri], pin["generation"]
        if (pin["mode"] != "gcs" or not isinstance(gen, str) or not re.fullmatch(r"[1-9][0-9]*", gen)
                or pin["md5"] != entry.md5 or type(pin["bytes"]) is not int or pin["bytes"] != entry.size):
            raise ValueError(f"Inventory pin mismatch for {uri} in {source}")
        if live_meta is not None:
            meta = live_meta.get(uri)
            if meta is None or str(meta.get("generation", "")) != gen or str(meta.get("size", "")) != str(entry.size):
                raise ValueError(f"Stale live GCS generation/size for {uri} in {source}")
            md5_b64 = _meta_field(meta, "md5Hash", "md5_hash")
            if md5_b64 is not None and md5_b64 != entry.content_md5:
                raise ValueError(f"Stale live GCS MD5 for {uri} in {source}")
        validated[uri] = dict(pin)
    return validated


def _publish_inventory_part_gcs(gcs_uri, raw_bytes, expected_sha):
    """Create-only upload of an inventory part; on create conflict verify identical bytes at destination."""
    try:
        upload_stream(gcloud(), gcs_uri, lambda sink: sink.write(raw_bytes))
    except subprocess.CalledProcessError as upload_exc:
        try:
            remote = _read_gcs_object_if_exists(gcs_uri)
        except Exception:
            raise upload_exc
        if remote is None or remote != raw_bytes or hashlib.sha256(remote).hexdigest()[:16] != expected_sha:
            raise upload_exc


class GcloudStagingStore:
    """cat1.fetch_bucket.Archive store backed exclusively by generation-qualified gcloud storage commands."""

    def __init__(self):
        self._lock = threading.Lock()
        self._prefetched_meta = {}
        self._prefetched_small = {}

    def set_prefetched_meta(self, meta_by_uri):
        with self._lock:
            self._prefetched_meta.update(meta_by_uri)

    def prefetch_small_batch(self, paths, limit):
        """Batch-fetch and cryptographically verify small metadata objects listed in prefetched_meta."""
        eligible, total_size = [], 0
        with self._lock:
            for path in paths:
                meta = self._prefetched_meta.get(path)
                if meta is None:
                    continue
                gen, size_raw = str(meta.get("generation", "")), str(meta.get("size", ""))
                enc, md5_b64 = _meta_field(meta, "contentEncoding", "content_encoding"), _meta_field(meta, "md5Hash", "md5_hash")
                if re.fullmatch(r"[1-9][0-9]*", gen) and size_raw.isdecimal() and 0 <= int(size_raw) <= limit and enc in (None, "identity") and md5_b64 is not None:
                    eligible.append((path, gen, int(size_raw), md5_b64))
                    total_size += int(size_raw)
        if len(eligible) < 2:
            return
        gen_uris = [f"{p}#{g}" for p, g, _sz, _md5 in eligible]
        env = dict(
            os.environ,
            CLOUDSDK_STORAGE_PROCESS_COUNT=CLOUDSDK_STORAGE_PROCESS_COUNT,
            CLOUDSDK_STORAGE_THREAD_COUNT=CLOUDSDK_STORAGE_THREAD_COUNT,
        )
        try:
            raw = _run_gcloud_stream(
                storage_command(gcloud(), "cat", *gen_uris),
                uri=f"{gen_uris[0]} (+{len(gen_uris) - 1} more)", max_bytes=total_size, action="cat", env=env,
            )
        except (OSError, RuntimeError, ValueError) as exc:
            raise fetch_bucket.Unavailable(f"Batched staged metadata read failed ({len(eligible)} objects): {exc}") from exc
        if len(raw) != total_size:
            raise fetch_bucket.Unavailable(f"Batched staged metadata size mismatch: expected {total_size}, got {len(raw)}")
        verified_chunks, offset = {}, 0
        for path, gen, sz, md5_b64 in eligible:
            chunk = raw[offset:offset + sz]
            offset += sz
            if base64.b64encode(hashlib.md5(chunk).digest()).decode("ascii") != md5_b64:
                raise fetch_bucket.Unavailable(f"Batched staged metadata MD5 mismatch for {path}#{gen}")
            verified_chunks[path] = chunk
        with self._lock:
            self._prefetched_small.update(verified_chunks)

    def small(self, path, limit):
        with self._lock:
            cached = self._prefetched_small.pop(path, None)
        if cached is not None:
            if len(cached) > limit:
                raise fetch_bucket.Unavailable(f"Invalid staged metadata object: {path}")
            return cached
        try:
            meta = _describe_gcs_object(path, allow_missing=True)
        except (OSError, RuntimeError, ValueError) as exc:
            raise fetch_bucket.Unavailable(f"Could not describe staged metadata: {path}: {exc}") from exc
        if meta is None:
            raise fetch_bucket.MissingMetadata(f"No staged metadata: {path}")
        generation = str(meta.get("generation", ""))
        size_raw = str(meta.get("size", ""))
        encoding = _meta_field(meta, "contentEncoding", "content_encoding")
        md5_b64 = _meta_field(meta, "md5Hash", "md5_hash")
        if (not re.fullmatch(r"[1-9][0-9]*", generation)
                or not size_raw.isdecimal()
                or not 0 <= int(size_raw) <= limit
                or encoding not in (None, "identity")):
            raise fetch_bucket.Unavailable(f"Invalid staged metadata object: {path}")
        size = int(size_raw)
        try:
            raw = stream_gcs_bytes(f"{path}#{generation}", project=PROJECT, max_bytes=limit)
        except (OSError, RuntimeError, ValueError) as exc:
            raise fetch_bucket.Unavailable(f"Could not read staged metadata {path}#{generation}: {exc}") from exc
        if len(raw) != size:
            raise fetch_bucket.Unavailable(f"Staged metadata size mismatch for {path}#{generation}")
        if md5_b64 is not None:
            actual_b64 = base64.b64encode(hashlib.md5(raw).digest()).decode("ascii")
            if actual_b64 != md5_b64:
                raise fetch_bucket.Unavailable(f"Staged metadata MD5 mismatch for {path}#{generation}")
        return raw

    def stat(self, path, generation):
        gen_uri = f"{path}#{generation}"
        with self._lock:
            meta = self._prefetched_meta.get(path)
        if meta is None or str(meta.get("generation", "")) != str(generation):
            try:
                meta = _describe_gcs_object(gen_uri, allow_missing=False)
            except (OSError, RuntimeError, ValueError) as exc:
                raise fetch_bucket.Unavailable(f"Could not verify staged object: {gen_uri}: {exc}") from exc
        obs_gen = str(meta.get("generation", ""))
        size_raw = str(meta.get("size", ""))
        if not re.fullmatch(r"[1-9][0-9]*", obs_gen) or not size_raw.isdecimal():
            raise fetch_bucket.Unavailable(f"Invalid GCS metadata for {gen_uri}")
        md5_b64 = _meta_field(meta, "md5Hash", "md5_hash")
        encoding = _meta_field(meta, "contentEncoding", "content_encoding")
        crc32c = _meta_field(meta, "crc32c", "crc32c_hash")
        return obs_gen, int(size_raw), md5_b64, encoding, crc32c

    def read(self, path, generation, offset, length):
        if offset < 0 or length < 0:
            raise fetch_bucket.Unavailable(f"Invalid byte range ({offset}, {length}) for {path}#{generation}")
        if length == 0:
            return b""
        gen_uri = f"{path}#{generation}"
        try:
            raw = stream_gcs_bytes(
                gen_uri,
                project=PROJECT,
                max_bytes=length,
                extra_args=(f"--range={offset}-{offset + length - 1}",),
            )
        except (OSError, RuntimeError, ValueError) as exc:
            raise fetch_bucket.Unavailable(f"Could not read staged range {gen_uri}: {exc}") from exc
        if len(raw) != length:
            raise fetch_bucket.Unavailable(f"Short staged range read for {gen_uri}: {len(raw)} != {length}")
        return raw

    def read_verified_object(self, verified):
        """Stream an exact pinned GCS generation and verify size and MD5 on the exact bytes read."""
        gen_uri = f"{verified.path}#{verified.generation}"
        raw = stream_gcs_bytes(gen_uri, project=PROJECT, max_bytes=verified.size)
        if len(raw) != verified.size:
            raise ValueError(
                f"Staged object byte count mismatch for {gen_uri}: expected {verified.size}, got {len(raw)}"
            )
        actual_md5 = hashlib.md5(raw).hexdigest()
        if actual_md5 != verified.md5:
            raise ValueError(
                f"Staged object MD5 mismatch for {gen_uri}: expected {verified.md5}, got {actual_md5}"
            )
        actual_sha256 = hashlib.sha256(raw).hexdigest()
        return raw, actual_md5, actual_sha256


def list_gcs_parquet_objects(prefix_uri):
    """List parquet objects and their GCS generations under prefix_uri via gcloud storage ls --json."""
    cmd = storage_command(gcloud(), "ls", "--json", "--recursive", prefix_uri)
    raw = _run_gcloud_stream(cmd, uri=prefix_uri, max_bytes=ESA_MANIFEST_MAX_BYTES, action="ls")
    records = json.loads(raw.decode("utf-8")) if raw.strip() else []
    if not isinstance(records, list):
        raise ValueError("Expected JSON array from gcloud storage ls --json")
    objects = {}
    for rec in records:
        if rec.get("type") in {"prefix", "folder", "managed_folder"}:
            continue
        if rec.get("type") != "cloud_object":
            raise ValueError(f"Unexpected gcloud listing resource type: {rec.get('type')!r}")
        meta = rec["metadata"]
        generation = str(meta["generation"])
        if not re.fullmatch(r"[1-9][0-9]*", generation):
            raise ValueError(f"Invalid GCS object generation: {generation!r}")
        pa_path = f"{meta['bucket']}/{meta['name']}"
        if not pa_path.endswith(".parquet"):
            continue
        if pa_path in objects:
            raise ValueError(f"Duplicate GCS object in listing: {pa_path}")
        objects[pa_path] = generation
    return objects


def _read_gcs_object_if_exists(uri, *, max_bytes=CHECKPOINT_MAX_BYTES):
    """Return bounded bytes of a GCS object if it exists, or None only on a specific missing-object error."""
    try:
        return stream_gcs_bytes(uri, project=PROJECT, max_bytes=max_bytes)
    except _GcsCommandError as exc:
        if gcs_missing(exc.stderr, uri):
            return None
        raise


def checkpoint_gcs_uri_for(checkpoint_gcs_prefix, gaia_path, file_config):
    """Deterministic create-only GCS object URI keyed by Gaia file path and full pinned config."""
    stem = Path(gaia_path).stem
    path_digest = hashlib.sha256(str(gaia_path).encode("utf-8")).hexdigest()[:12]
    cfg_digest = _config_digest(file_config)
    return f"{checkpoint_gcs_prefix}/checkpoints/{stem}_{path_digest}_{cfg_digest}.json"


def _upload_json_create_only(uri, payload):
    """Publish a JSON payload to a new GCS object with --if-generation-match=0 via backup_upload."""
    raw = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode("utf-8")
    upload_stream(gcloud(), uri, lambda sink: sink.write(raw))
    return hashlib.sha256(raw).hexdigest()


def _payloads_scientifically_equal(a, b):
    return (
        a["gaia_path"] == b["gaia_path"]
        and a["config"] == b["config"]
        and a["hits_by_epoch"] == b["hits_by_epoch"]
        and a["metrics"]["rows"] == b["metrics"]["rows"]
        and a["metrics"]["missing_g_mag_reasons"] == b["metrics"]["missing_g_mag_reasons"]
    )


def _publish_or_verify_gcs_checkpoint(gcs_uri, payload, gaia_path, config, *, catalog_size=None):
    """Create-only upload to GCS; on a create conflict validate the existing remote checkpoint."""
    try:
        _upload_json_create_only(gcs_uri, payload)
        return payload
    except Exception as upload_exc:
        try:
            remote_bytes = _read_gcs_object_if_exists(gcs_uri)
        except Exception:
            raise upload_exc
        if remote_bytes is None:
            raise upload_exc
        remote_raw = json.loads(remote_bytes.decode("utf-8"), parse_constant=_reject_nonfinite)
        remote_payload = validate_checkpoint_payload(
            remote_raw, gaia_path, config, catalog_size=catalog_size, source=gcs_uri,
        )
        if not _payloads_scientifically_equal(remote_payload, payload):
            raise ValueError(
                f"Create conflict at {gcs_uri}: existing remote checkpoint disagrees with computed result"
            )
        return remote_payload


def _init_worker(ztf_unit, base_config, checkpoint_dir, checkpoint_gcs_prefix, use_gcs):
    _WORKER_STATE["ztf_unit"] = ztf_unit
    _WORKER_STATE["base_config"] = base_config
    _WORKER_STATE["checkpoint_dir"] = Path(checkpoint_dir)
    _WORKER_STATE["checkpoint_gcs_prefix"] = checkpoint_gcs_prefix
    _WORKER_STATE["store"] = GcloudStagingStore() if use_gcs else None


def _read_gaia_parquet_verified(gaia_path, *, file_pin=None, store=None):
    """Read exact verified GaiaSource Parquet bytes (generation+digest bound) into a PyArrow table."""
    mode = (file_pin or {}).get("mode")
    if mode == "gcs" or (mode is None and str(gaia_path).startswith("gs://")):
        if store is None:
            store = GcloudStagingStore()
        if not file_pin or not file_pin.get("generation") or not file_pin.get("md5") or not file_pin.get("bytes"):
            raise ValueError(f"Cloud GaiaSource read requires verified generation, MD5, and size pin: {gaia_path}")
        verified = fetch_bucket.Verified(
            path=str(gaia_path),
            generation=str(file_pin["generation"]),
            md5=str(file_pin["md5"]),
            size=int(file_pin["bytes"]),
        )
        raw, actual_md5, actual_sha256 = store.read_verified_object(verified)
        pin_out = {
            "path": verified.path,
            "generation": verified.generation,
            "md5": actual_md5,
            "sha256": actual_sha256,
            "bytes": len(raw),
        }
    else:
        raw, actual_md5, actual_sha256, actual_gen = _read_safe_local_bytes(
            gaia_path, expected_pin=file_pin,
        )
        pin_out = {
            "path": str(gaia_path),
            "generation": actual_gen,
            "md5": actual_md5,
            "sha256": actual_sha256,
            "bytes": len(raw),
        }
    table = pq.read_table(pa.BufferReader(raw), columns=list(GAIA_COLUMNS))
    return table, pin_out


def scan_one_gaia_file(gaia_path, *, ztf_unit, config, checkpoint_dir,
                       checkpoint_gcs_prefix=None, file_pin=None, store=None, catalog_size=None):
    """Scan one verified GaiaSource parquet file or resume only after destination verification."""
    ckpt_path = checkpoint_path_for(checkpoint_dir, gaia_path, config)
    gcs_uri = (
        checkpoint_gcs_uri_for(checkpoint_gcs_prefix, gaia_path, config)
        if checkpoint_gcs_prefix is not None else None
    )

    if gcs_uri is not None:
        existing_bytes = _read_gcs_object_if_exists(gcs_uri)
        if existing_bytes is not None:
            remote_raw = json.loads(existing_bytes.decode("utf-8"), parse_constant=_reject_nonfinite)
            remote_payload = validate_checkpoint_payload(
                remote_raw, gaia_path, config, catalog_size=catalog_size, source=gcs_uri,
            )
            if ckpt_path.exists():
                local_payload = read_checkpoint(ckpt_path, gaia_path, config, catalog_size=catalog_size)
                if not _payloads_scientifically_equal(local_payload, remote_payload):
                    raise ValueError(
                        f"Local cache {ckpt_path} disagrees with remote checkpoint {gcs_uri}"
                    )
            else:
                write_checkpoint_atomic(ckpt_path, remote_payload)
            return remote_payload, True

        if ckpt_path.exists():
            local_payload = read_checkpoint(ckpt_path, gaia_path, config, catalog_size=catalog_size)
            verified_payload = _publish_or_verify_gcs_checkpoint(
                gcs_uri, local_payload, gaia_path, config, catalog_size=catalog_size,
            )
            confirmed_bytes = _read_gcs_object_if_exists(gcs_uri)
            if confirmed_bytes is None:
                raise RuntimeError(f"Checkpoint could not be verified at destination after upload: {gcs_uri}")
            confirmed_raw = json.loads(confirmed_bytes.decode("utf-8"), parse_constant=_reject_nonfinite)
            confirmed_payload = validate_checkpoint_payload(
                confirmed_raw, gaia_path, config, catalog_size=catalog_size, source=gcs_uri,
            )
            if not _payloads_scientifically_equal(confirmed_payload, verified_payload):
                raise ValueError(f"Destination checkpoint mismatch after upload: {gcs_uri}")
            return confirmed_payload, True
    elif ckpt_path.exists():
        payload = read_checkpoint(ckpt_path, gaia_path, config, catalog_size=catalog_size)
        return payload, True

    t0 = time.perf_counter()
    rss_before = current_rss_mib()
    table, verified_pin = _read_gaia_parquet_verified(gaia_path, file_pin=file_pin, store=store)
    cols, g_is_null, missing_g_mag_reasons = _extract_gaia_columns(table, context=str(gaia_path))
    dec_arr = np.asarray(cols["dec"], dtype=np.float64)
    finite_dec = dec_arr[np.isfinite(dec_arr)]
    dec_min = float(np.min(finite_dec)) if len(finite_dec) else None
    dec_max = float(np.max(finite_dec)) if len(finite_dec) else None

    hits_by_epoch = {}
    for ep in config["epochs"]:
        ep_hits = _match_gaia_chunk_with_reasons(
            ztf_unit,
            cols["source_id"],
            cols["ra"],
            cols["dec"],
            cols["ref_epoch"],
            cols["pmra"],
            cols["pmdec"],
            cols["phot_g_mean_mag"],
            target_epoch=float(ep),
            radius_arcsec=config["match_radius_arcsec"],
            g_is_null=g_is_null,
        )
        hits_by_epoch[_epoch_key(ep)] = [list(h) for h in ep_hits]
    primary_key = _epoch_key(config["target_epoch"])
    primary_hits = hits_by_epoch[primary_key]
    rss_after = current_rss_mib()
    wall_seconds = time.perf_counter() - t0
    payload = {
        "schema_version": CHECKPOINT_SCHEMA_VERSION,
        "gaia_path": str(gaia_path),
        "config": config,
        "metrics": {
            "rows": int(len(table)),
            "hits": int(len(primary_hits)),
            "hits_by_epoch": {k: len(v) for k, v in hits_by_epoch.items()},
            "missing_g_mag_reasons": missing_g_mag_reasons,
            "gaia_md5": verified_pin["md5"],
            "gaia_sha256": verified_pin["sha256"],
            "gaia_bytes": verified_pin["bytes"],
            "wall_seconds": round(wall_seconds, 6),
            "rss_before_mib": round(rss_before, 2),
            "rss_after_mib": round(rss_after, 2),
            "worker_peak_rss_mib": round(current_peak_rss_mib(), 2),
            "dec_min": round(dec_min, 4) if dec_min is not None else None,
            "dec_max": round(dec_max, 4) if dec_max is not None else None,
        },
        "hits_by_epoch": hits_by_epoch,
    }
    validate_checkpoint_payload(payload, gaia_path, config, catalog_size=catalog_size, source=str(gaia_path))
    if gcs_uri is not None:
        payload = _publish_or_verify_gcs_checkpoint(
            gcs_uri, payload, gaia_path, config, catalog_size=catalog_size,
        )
    write_checkpoint_atomic(ckpt_path, payload)
    return payload, False


def _worker_ping(_idx):
    return True


def _worker_scan(item):
    gaia_path, file_pin = item
    file_config = dict(
        _WORKER_STATE["base_config"],
        gaia_generation=str(file_pin["generation"]),
        gaia_md5=str(file_pin["md5"]),
    )
    return scan_one_gaia_file(
        gaia_path,
        ztf_unit=_WORKER_STATE["ztf_unit"],
        config=file_config,
        checkpoint_dir=_WORKER_STATE["checkpoint_dir"],
        checkpoint_gcs_prefix=_WORKER_STATE["checkpoint_gcs_prefix"],
        file_pin=file_pin,
        store=_WORKER_STATE["store"],
        catalog_size=len(_WORKER_STATE["ztf_unit"]),
    )


def select_gaia_files(all_files, *, limit_files=None, sample_files=None):
    """Select all, first N, or N deterministically evenly spaced GaiaSource files."""
    if limit_files is not None and sample_files is not None:
        raise ValueError("Specify at most one of --limit-files and --sample-files")
    ordered = sorted(all_files)
    if limit_files is not None:
        if limit_files <= 0 or limit_files > len(ordered):
            raise ValueError(f"Invalid --limit-files {limit_files} for {len(ordered)} files")
        return ordered[:limit_files], f"first_{limit_files}"
    if sample_files is not None:
        if sample_files <= 0 or sample_files > len(ordered):
            raise ValueError(f"Invalid --sample-files {sample_files} for {len(ordered)} files")
        indices = [i * len(ordered) // sample_files for i in range(sample_files)]
        return [ordered[i] for i in indices], f"uniform_stride_{sample_files}_of_{len(ordered)}"
    return ordered, f"all_{len(ordered)}"


def _consume_veb_batch(veb, sids, freqs, *, freq_reasons=None):
    duplicate_ids = 0
    invalid_freq = 0
    for sid, freq in zip(sids, freqs, strict=True):
        sid_int = _validate_source_id_scalar(sid, label="VariEclipsingBinary source_id")
        if freq is None:
            norm_freq = None
            invalid_freq += 1
            if freq_reasons is not None:
                freq_reasons["null"] += 1
        elif isinstance(freq, (bool, np.bool_)) or not isinstance(freq, (int, float, np.integer, np.floating)):
            raise ValueError(f"Invalid VariEclipsingBinary frequency type for source_id={sid_int}: {freq!r}")
        elif not math.isfinite(float(freq)):
            norm_freq = None
            invalid_freq += 1
            if freq_reasons is not None:
                freq_reasons["nonfinite"] += 1
        elif float(freq) <= 0.0:
            norm_freq = None
            invalid_freq += 1
            if freq_reasons is not None:
                freq_reasons["non_positive"] += 1
        else:
            norm_freq = float(freq)
        if sid_int in veb:
            duplicate_ids += 1
            if veb[sid_int] != norm_freq:
                raise ValueError(f"Conflicting duplicate VariEclipsingBinary entry for source_id={sid_int}")
            raise ValueError(f"Duplicate VariEclipsingBinary entry for source_id={sid_int}")
        veb[sid_int] = norm_freq
    return len(sids), duplicate_ids, invalid_freq


def _extract_veb_columns(table, *, context):
    """Validate VariEclipsingBinary Arrow schema and null counts before conversion."""
    schema = table.schema
    for name in ("source_id", "frequency"):
        if schema.names.count(name) != 1:
            raise ValueError(f"{context}: missing or duplicate VariEclipsingBinary column {name!r}")
    sid_arr = _extract_arrow_source_ids(table, context=context)
    freq_type = schema.field("frequency").type
    if not pa.types.is_floating(freq_type):
        raise ValueError(f"{context}: VariEclipsingBinary frequency Arrow type must be floating-point, got {freq_type}")
    return sid_arr.tolist(), table.column("frequency").to_pylist()


def load_veb_map(veb_paths, *, use_gcs=True, workers=DEFAULT_VEB_WORKERS, file_pins=None, store=None):
    """Load source_id -> frequency from verified VariEclipsingBinary parquet files with generation/digest pins."""
    if isinstance(veb_paths, (str, bytes, Path)):
        raise ValueError("veb_paths must be a sequence of paths")
    if use_gcs:
        if store is None:
            store = GcloudStagingStore()
        canonical_paths = []
        seen = set()
        for raw_p in veb_paths:
            p_str = str(raw_p)
            if not p_str.startswith("gs://"):
                raise ValueError(f"Cloud VEB read requires gs:// URI, got {p_str!r}")
            if p_str in seen:
                raise ValueError(f"Duplicate VariEclipsingBinary input path: {p_str}")
            seen.add(p_str)
            canonical_paths.append(p_str)
    else:
        canonical_paths = _canonicalize_local_paths(
            veb_paths, expected_suffixes={".parquet"}, label="VariEclipsingBinary",
        )

    def read_one(path):
        pin = (file_pins or {}).get(path)
        if use_gcs:
            if not pin or not pin.get("generation") or not pin.get("md5") or not pin.get("bytes"):
                raise ValueError(f"Cloud VEB read requires verified generation, MD5, and size pin: {path}")
            verified = fetch_bucket.Verified(
                path=path,
                generation=str(pin["generation"]),
                md5=str(pin["md5"]),
                size=int(pin["bytes"]),
            )
            raw, actual_md5, actual_sha256 = store.read_verified_object(verified)
            pin_record = {
                "path": path,
                "generation": verified.generation,
                "md5": actual_md5,
                "sha256": actual_sha256,
                "bytes": len(raw),
            }
        else:
            raw, actual_md5, actual_sha256, actual_gen = _read_safe_local_bytes(path, expected_pin=pin)
            pin_record = {
                "path": path,
                "generation": actual_gen,
                "md5": actual_md5,
                "sha256": actual_sha256,
                "bytes": len(raw),
            }
        tb = pq.read_table(pa.BufferReader(raw), columns=["source_id", "frequency"])
        sids, freqs = _extract_veb_columns(tb, context=path)
        return sids, freqs, pin_record

    veb = {}
    duplicate_ids = 0
    invalid_freq = 0
    freq_reasons = Counter()
    total_rows = 0
    file_pin_records = []
    if workers <= 1 or len(canonical_paths) <= 1:
        batches = (read_one(p) for p in canonical_paths)
        for sids, freqs, pin_rec in batches:
            n_rows, n_dup, n_inv = _consume_veb_batch(veb, sids, freqs, freq_reasons=freq_reasons)
            total_rows += n_rows
            duplicate_ids += n_dup
            invalid_freq += n_inv
            file_pin_records.append(pin_rec)
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for sids, freqs, pin_rec in pool.map(read_one, canonical_paths):
                n_rows, n_dup, n_inv = _consume_veb_batch(veb, sids, freqs, freq_reasons=freq_reasons)
                total_rows += n_rows
                duplicate_ids += n_dup
                invalid_freq += n_inv
                file_pin_records.append(pin_rec)
    file_pin_records.sort(key=lambda rec: rec["path"])
    return veb, {
        "veb_files": len(canonical_paths),
        "veb_rows": total_rows,
        "veb_unique_ids": len(veb),
        "veb_duplicate_ids": duplicate_ids,
        "veb_invalid_frequency": invalid_freq,
        "veb_invalid_frequency_reasons": dict(sorted(freq_reasons.items())),
        "veb_file_pins": file_pin_records,
    }


def _empty_type_band_counts(types):
    return {t: {b: 0 for b in BAND_COLUMNS} for t in (*types, "both")}


def _bump(stage_counts, var_type, band):
    stage_counts[var_type][band] += 1
    stage_counts["both"][band] += 1


def _resolve_s1_cone_matches(catalog, hits_by_index):
    """Apply the preregistered per-cone S1 veto (docs/LITERATURE_TRUTH.md:50; literature_truth.GaiaMatch.match).

    Returns (cone_matches, match_failures) where:
    - cone_matches maps ztf_row_index -> (source_id, g_mag) for every ZTF row whose cone contains
      exactly one staged GaiaSource counterpart with usable propagation (known=True).
    - match_failures counts per-row positional rejection reasons (no_match, ambiguous_multi_gaia,
      unpropagated_single_gaia).
    """
    match_failures = Counter()
    cone_matches = {}
    for idx in range(len(catalog.rows)):
        hits = hits_by_index.get(idx, ())
        if not hits:
            match_failures["no_match"] += 1
            continue
        if len(hits) > 1:
            match_failures["ambiguous_multi_gaia"] += 1
            continue
        sid, g_mag, known = hits[0]
        if not known:
            match_failures["unpropagated_single_gaia"] += 1
            continue
        cone_matches[idx] = (int(sid), g_mag)
    return cone_matches, match_failures


def _dedup_ambiguous_qualifying(qualifying_by_index):
    """Group qualifying rows at an intermediate stage by Gaia source_id and reject >1 qualifying row.

    When applied to intermediate stages S1-S3, this is a tool choice (not preregistered, chosen
    after seeing DR4 data): cat1/calibration/literature_truth.py:472-485 defines reverse-ambiguity
    grouping only on final select() survivors (S4).
    Returns (unique_by_index, ambiguous_row_count, ambiguous_sids).
    """
    by_sid = defaultdict(list)
    for idx, payload in qualifying_by_index.items():
        by_sid[int(payload[0])].append(idx)
    ambiguous_sids = {sid for sid, idxs in by_sid.items() if len(idxs) > 1}
    unique_by_index = {
        idx: payload
        for idx, payload in qualifying_by_index.items()
        if int(payload[0]) not in ambiguous_sids
    }
    ambiguous_row_count = sum(len(idxs) for sid, idxs in by_sid.items() if sid in ambiguous_sids)
    return unique_by_index, ambiguous_row_count, ambiguous_sids


def _resolve_s1_matches(catalog, hits_by_index):
    """Apply preregistered per-cone S1 veto followed by tool-choice S1 reverse grouping.

    The per-cone veto follows docs/LITERATURE_TRUTH.md:50 ("Reject any cone with more than one
    staged counterpart") and cat1/calibration/literature_truth.py:317-326 so a failed cone
    (multi-Gaia or unpropagated) never poisons another row's valid sole match. Reverse-ambiguity
    grouping at S1 is a tool choice, not preregistered, chosen after seeing DR4 data (the reference
    groups only final select() survivors at S4).
    """
    cone_matches, match_failures = _resolve_s1_cone_matches(catalog, hits_by_index)
    s1_unique, ambig_rows, ambiguous_sids = _dedup_ambiguous_qualifying(cone_matches)
    if ambig_rows:
        match_failures["ambiguous_multi_ztf"] += ambig_rows
    return s1_unique, match_failures, ambiguous_sids


def _resolve_s1_matches_strict_pre_veto(catalog, hits_by_index):
    """Stricter pre-veto reverse-incidence sensitivity variant (NOT preregistered; chosen after seeing DR4 data).

    Marks a Gaia source_id as ambiguous whenever >1 distinct ZTF row touches it in raw cone hits,
    including rows whose own cone fails as multi-Gaia or unpropagated. Emitted only as a labelled
    sensitivity diagnostic, never as the primary preregistered count.
    """
    incident_ztf_by_sid = defaultdict(set)
    for idx in range(len(catalog.rows)):
        for sid, _g_mag, _known in hits_by_index.get(idx, ()):
            incident_ztf_by_sid[int(sid)].add(idx)
    ambiguous_sids = {sid for sid, idxs in incident_ztf_by_sid.items() if len(idxs) > 1}

    cone_matches, match_failures = _resolve_s1_cone_matches(catalog, hits_by_index)
    strict_matches = {}
    for idx, (sid, g_mag) in cone_matches.items():
        if sid in ambiguous_sids:
            match_failures["ambiguous_multi_ztf"] += 1
            continue
        strict_matches[idx] = (sid, g_mag)
    return strict_matches, match_failures, ambiguous_sids


def _count_stage_no_reverse_dedup(catalog, qualifying_by_index):
    """Count qualifying rows by Q1 Gaia G band WITHOUT reverse grouping (z2b-comparable form)."""
    counts = _empty_type_band_counts(EB_TYPES)
    for idx, (_sid, g_mag) in qualifying_by_index.items():
        _bump(counts, catalog.rows[idx].var_type, q1_band(g_mag))
    return counts


def _count_unique_stage(catalog, qualifying_by_index):
    """Apply tool-choice reverse-ambiguity grouping at an intermediate stage and return Q1 band counts."""
    counts = _empty_type_band_counts(EB_TYPES)
    unique_by_index, ambig_rows, ambig_sids = _dedup_ambiguous_qualifying(qualifying_by_index)
    for idx, (_sid, g_mag) in unique_by_index.items():
        _bump(counts, catalog.rows[idx].var_type, q1_band(g_mag))
    return counts, unique_by_index, ambig_rows, ambig_sids


_REQUIRED_TIMING_POLICY_KEYS = (
    "dr4_start_utc",
    "dr4_end_exclusive_utc",
    "max_timing_duration_fraction",
    "timing_sigma_multiplier",
)


class _PrecomputedGaiaMatcher:
    """Adapter from streamed GaiaSource shard hits to cat1/calibration/literature_truth.GaiaMatch.match."""

    def __init__(self, hits_by_index, *, apply_s2):
        self._hits_by_index = hits_by_index
        self._apply_s2 = bool(apply_s2)

    def match(self, eclipse):
        idx = int(eclipse.catalogue_id)
        hits = self._hits_by_index.get(idx, ())
        if not hits:
            return None, "no_position_match"
        if len(hits) != 1 or not hits[0][2]:
            return None, "ambiguous_or_unpropagated_position"
        sid, g_mag, _known = hits[0]
        if self._apply_s2:
            g_for_select = float(g_mag) if (g_mag is not None and math.isfinite(g_mag)) else math.nan
        else:
            # S2 magnitude plausibility is not applied; pass neutral finite 0.0 so literature_truth.select
            # preserves rows with missing Gaia G mag (the real g_mag is kept for Q1 band assignment).
            g_for_select = 0.0
        return ({"source_id": int(sid), "phot_g_mean_mag": g_for_select}, 0.0), None


def _build_reference_select_policy(policy, *, s2_applied, active_window):
    """Prepare a policy copy for cat1/calibration/literature_truth.select without mutating caller policy."""
    select_policy = dict(policy)
    if any(key not in select_policy for key in _REQUIRED_TIMING_POLICY_KEYS):
        base_policy, _ = load_policy()
        for key in _REQUIRED_TIMING_POLICY_KEYS:
            select_policy.setdefault(key, base_policy[key])
    mag_bounds = dict(select_policy.get("gaia_minus_catalogue_mag", {}))
    if s2_applied:
        mag_bounds["ztf"] = [float(active_window[0]), float(active_window[1])]
    else:
        # Neutral pass-through bounds paired with stub g=0.0, mag=0.0 when S2 is not applied.
        mag_bounds["ztf"] = [-1.0, 1.0]
    select_policy["gaia_minus_catalogue_mag"] = mag_bounds
    return select_policy


def _select_s4_via_literature_truth(catalog, hits_by_index, veb, policy, *,
                                    s2_applied, active_window, mag_band):
    """Produce preregistered final S4 grouping by calling cat1/calibration/literature_truth.select.

    Drives cat1/calibration/literature_truth.select directly (never re-implementing S4 selection)
    with _PrecomputedGaiaMatcher and stub Eclipse records for non-applicable S5/S6 fields, then
    applies cat1/calibration/literature_truth.py:472-485's exact options[source_id] unique-row
    within-catalogue grouping.
    """
    matcher = _PrecomputedGaiaMatcher(hits_by_index, apply_s2=s2_applied)
    select_policy = _build_reference_select_policy(
        policy, s2_applied=s2_applied, active_window=active_window,
    )
    matched_sids = {
        int(hits[0][0])
        for hits in hits_by_index.values()
        if len(hits) == 1 and hits[0][2]
    }
    eb = {sid: {"frequency": veb[sid]} for sid in matched_sids if sid in veb}

    def _iter_stub_eclipses():
        for idx, row in enumerate(catalog.rows):
            if s2_applied:
                raw_mag = row.rmag if mag_band == "rmag" else row.gmag
                cat_mag = float(raw_mag) if (raw_mag is not None and math.isfinite(raw_mag)) else math.nan
            else:
                cat_mag = 0.0
            yield Eclipse(
                catalogue_id=str(idx),
                ra=row.ra,
                dec=row.dec,
                mag=cat_mag,
                epoch=0.0,
                time_system="BJD(TDB)",
                offset_jd=GAIA_OFFSET_JD,
                period=row.period,
                epoch_error=0.0,
                period_error=0.0,
                width=0.1,
            )

    select_counts = Counter()
    options = defaultdict(list)
    qualifying_indices = set()
    for selected in literature_truth.select(
        _iter_stub_eclipses(), "ztf", None, matcher, set(), eb, select_policy, select_counts,
    ):
        idx = int(selected["catalogue_id"])
        sid = int(selected["source_id"])
        qualifying_indices.add(idx)
        options[sid].append(idx)

    # Exact cat1/calibration/literature_truth.py:483-490 within-catalogue grouping (len(rows) == 1).
    counts = _empty_type_band_counts(EB_TYPES)
    unique_by_index = {}
    ambiguous_rows = 0
    ambiguous_sids = set()
    for sid, idxs in options.items():
        if len(idxs) != 1:
            ambiguous_rows += len(idxs)
            ambiguous_sids.add(sid)
            select_counts["ambiguous_within_catalogue"] += len(idxs)
        else:
            idx = idxs[0]
            true_g_mag = hits_by_index[idx][0][1]
            unique_by_index[idx] = (sid, true_g_mag)
            _bump(counts, catalog.rows[idx].var_type, q1_band(true_g_mag))
            select_counts["accepted"] += 1
    return (
        counts,
        unique_by_index,
        qualifying_indices,
        ambiguous_rows,
        ambiguous_sids,
        dict(sorted(select_counts.items())),
    )


def _evaluate_strict_pre_veto_sensitivity(catalog, hits_by_index, veb, *,
                                          s2_applied, active_window, mag_band, tol, allow_aliases):
    """Evaluate the stricter pre-veto reverse-incidence variant as a labelled sensitivity diagnostic."""
    strict_s1_matches, strict_failures, strict_ambig_sids = _resolve_s1_matches_strict_pre_veto(
        catalog, hits_by_index,
    )
    strict_s1 = _empty_type_band_counts(EB_TYPES)
    strict_s2 = _empty_type_band_counts(EB_TYPES) if s2_applied else None
    strict_s3_no_s2 = _empty_type_band_counts(EB_TYPES)
    strict_s4_no_s2 = _empty_type_band_counts(EB_TYPES)
    strict_s3_with_s2 = _empty_type_band_counts(EB_TYPES) if s2_applied else None
    strict_s4_with_s2 = _empty_type_band_counts(EB_TYPES) if s2_applied else None

    for idx, (sid, g_mag) in strict_s1_matches.items():
        row = catalog.rows[idx]
        vt = row.var_type
        b_g = q1_band(g_mag)
        _bump(strict_s1, vt, b_g)

        passes_s2 = False
        if s2_applied:
            cat_mag = row.rmag if mag_band == "rmag" else row.gmag
            if (g_mag is not None and math.isfinite(g_mag)
                    and cat_mag is not None and math.isfinite(cat_mag)
                    and active_window[0] <= (g_mag - cat_mag) <= active_window[1]):
                passes_s2 = True
                _bump(strict_s2, vt, b_g)

        if sid not in veb:
            continue
        _bump(strict_s3_no_s2, vt, b_g)
        if s2_applied and passes_s2:
            _bump(strict_s3_with_s2, vt, b_g)

        freq = veb[sid]
        if freq is None or not math.isfinite(freq) or freq <= 0.0:
            continue
        if period_ratio(row.period * TDB_TO_TCB_PERIOD_FACTOR, 1.0 / freq, tol, allow_aliases) is not None:
            _bump(strict_s4_no_s2, vt, b_g)
            if s2_applied and passes_s2:
                _bump(strict_s4_with_s2, vt, b_g)

    return {
        "label": "stricter pre-veto reverse-incidence sensitivity diagnostic (NOT preregistered; chosen after seeing DR4 data)",
        "choice_timing": "chosen after seeing DR4 data",
        "primary_rule": False,
        "rule_description": (
            "Rejects any Gaia source_id touched by >1 distinct ZTF EB cone before discarding "
            "multi-Gaia or unpropagated cones (sensitivity diagnostic only; uses the same "
            "literature_truth.TDB_TO_TCB period convention as main S4)."
        ),
        "match_failures": dict(sorted(strict_failures.items())),
        "ambiguous_source_ids": len(strict_ambig_sids),
        "stages": {
            "S1_unique_1as_match_gaia_g": strict_s1,
            "S2_mag_plausibility": strict_s2,
            "S3_veb_without_S2": strict_s3_no_s2,
            "S4_period_without_S2": strict_s4_no_s2,
            "S3_veb_with_S2": strict_s3_with_s2,
            "S4_period_with_S2": strict_s4_with_s2,
        },
    }


def evaluate_stages(catalog, hits_by_index, veb, policy, *, target_epoch=DEFAULT_TARGET_EPOCH,
                    mag_window=None, mag_band=S0_MAG_BAND, mag_window_label=None,
                    scan_status="complete_full_scan", emitted_sensitivity_epochs=None):
    """Evaluate S0..S4 counts across Q1 bands per type (EA, EW, both), plus S5..S8 status.

    Preregistered vs tool-choice boundary (docs/LITERATURE_TRUTH.md and cat1/calibration/literature_truth.py):
    - Preregistered per-cone veto (docs/LITERATURE_TRUTH.md:50; GaiaMatch.match:317-326): reject any
      cone with >1 staged counterpart or an unpropagated sole hit. Failed cones never poison another
      row's valid sole match.
    - Preregistered final S4 grouping: produced directly by CALLING cat1/calibration/literature_truth.select
      (with _PrecomputedGaiaMatcher and stub Eclipse fields for non-applicable S5/S6) followed by
      literature_truth.build:472-485's exact options[source_id] unique-row grouping, never by a
      re-implementation.
    - Tool choices (NOT preregistered, chosen after seeing DR4 data): intermediate stage order, S0
      rmag binning, and per-stage reverse-ambiguity grouping at S1-S3 are NOT defined by
      literature_truth.py (which groups only final select() survivors). Both reverse-grouped S1/S3
      (tool choice) and without-reverse-grouping S1/S3 (z2b-comparable form) are reported, and
      stages are explicitly marked as non-cumulative.
    - Never invents a ZTF magnitude window when docs/LITERATURE_TRUTH.md has none.
    - ZTF HJD time scale has no source (2026-12-08, chosen after seeing DR4 data): main S4 keeps
      literature_truth.select's TDB_TO_TCB convention and emits exact S4 row flips without
      TDB_TO_TCB under tdb_to_tcb_period_scale_sensitivity.
    - Note on z2b difference: z2b (research/z2b_20261207_x.py:99-122) applies no reverse check
      at S1-S7 and only deduplicates at S8; any intended difference between z2b and
      docs/LITERATURE_TRUTH.md is an OPEN owner item, not decided here.
    - The stricter pre-veto reverse-incidence variant is reported only under
      strict_pre_veto_reverse_ambiguity_sensitivity (labelled sensitivity diagnostic, NOT
      preregistered, chosen after seeing DR4 data).
    - Counts S3 on VariEclipsingBinary membership only (sid in veb); invalid/null/non-positive
      VEB frequencies are rejected at S4 and logged as rejected_invalid_veb_frequency.
    - Always reports S3 and S4 both without S2 and with S2, and explicitly lists S5..S8 as
      not applied / not applicable.
    """
    if mag_band not in ("rmag", "gmag"):
        raise ValueError(f"Unsupported ZTF magnitude band: {mag_band!r}")
    if scan_status not in ("complete_full_scan", "partial_scan_not_a_count"):
        raise ValueError(f"Unsupported scan_status: {scan_status!r}")
    prereg_ztf_window = policy["gaia_minus_catalogue_mag"].get("ztf")
    if mag_window is not None:
        lo, hi = float(mag_window[0]), float(mag_window[1])
        if not (math.isfinite(lo) and math.isfinite(hi) and lo < hi):
            raise ValueError(f"Invalid magnitude window: {mag_window!r}")
        active_window = (lo, hi)
        s2_applied = True
        s2_status = mag_window_label or f"applied exploratory window [{lo}, {hi}] on G - {mag_band} (NOT preregistered)"
    elif prereg_ztf_window is not None:
        active_window = (float(prereg_ztf_window[0]), float(prereg_ztf_window[1]))
        s2_applied = True
        s2_status = f"applied preregistered window [{active_window[0]}, {active_window[1]}] on G - {mag_band}"
    else:
        active_window = None
        s2_applied = False
        s2_status = NO_ZTF_MAG_WINDOW_MSG

    tol = float(policy["period_relative_tolerance"])
    allow_aliases = bool(policy["allow_half_double_aliases"])
    present_types = tuple(t for t in EB_TYPES if any(r.var_type == t for r in catalog.rows)) or EB_TYPES

    s0 = _empty_type_band_counts(EB_TYPES)
    for row in catalog.rows:
        _bump(s0, row.var_type, q1_band(row.rmag))

    cone_matches, match_failures = _resolve_s1_cone_matches(catalog, hits_by_index)
    period_diagnostics = Counter()

    s2_qual = {}
    s3_no_s2_qual = {}
    s3_with_s2_qual = {}
    s4_no_s2_no_factor_qual = {}
    s4_with_s2_no_factor_qual = {}

    for idx, (sid, g_mag) in cone_matches.items():
        row = catalog.rows[idx]

        # S2 check (only if configured; never silently invented).
        passes_s2 = False
        if s2_applied:
            cat_mag = row.rmag if mag_band == "rmag" else row.gmag
            if (g_mag is not None and math.isfinite(g_mag)
                    and cat_mag is not None and math.isfinite(cat_mag)
                    and active_window[0] <= (g_mag - cat_mag) <= active_window[1]):
                passes_s2 = True
                s2_qual[idx] = (sid, g_mag)

        # S3: ESA VariEclipsingBinary membership only (intermediate stage order is a tool choice).
        if sid not in veb:
            continue
        s3_no_s2_qual[idx] = (sid, g_mag)
        if s2_applied and passes_s2:
            s3_with_s2_qual[idx] = (sid, g_mag)

        # M-B sensitivity pass (without TDB_TO_TCB) only; main S4 comes from literature_truth.select below.
        freq = veb[sid]
        if freq is not None and math.isfinite(freq) and freq > 0.0:
            if period_ratio(row.period, 1.0 / freq, tol, allow_aliases) is not None:
                s4_no_s2_no_factor_qual[idx] = (sid, g_mag)
                if s2_applied and passes_s2:
                    s4_with_s2_no_factor_qual[idx] = (sid, g_mag)

    # Preregistered final S4 grouping: call cat1/calibration/literature_truth.select directly.
    (
        s4_no_s2,
        s4_no_s2_unique,
        s4_no_s2_qual_main,
        s4_ar,
        s4_as,
        ref_select_counts_no_s2,
    ) = _select_s4_via_literature_truth(
        catalog, hits_by_index, veb, policy,
        s2_applied=False, active_window=None, mag_band=mag_band,
    )
    s4_no_s2_source_ids = {sid for sid, _g in s4_no_s2_unique.values()}

    if s2_applied:
        (
            s4_with_s2,
            s4_with_s2_unique,
            _s4_with_s2_qual_main,
            s4w_ar,
            s4w_as,
            ref_select_counts_with_s2,
        ) = _select_s4_via_literature_truth(
            catalog, hits_by_index, veb, policy,
            s2_applied=True, active_window=active_window, mag_band=mag_band,
        )
        s4_with_s2_source_ids = {sid for sid, _g in s4_with_s2_unique.values()}
    else:
        s4_with_s2 = None
        s4_with_s2_unique = None
        s4_with_s2_source_ids = None
        ref_select_counts_with_s2 = None

    # Period diagnostics over S3 members not accepted by literature_truth.select (consistent with main S4).
    for idx, (sid, _g_mag) in s3_no_s2_qual.items():
        row = catalog.rows[idx]
        vt = row.var_type
        freq = veb[sid]
        if freq is None or not math.isfinite(freq) or freq <= 0.0:
            period_diagnostics["rejected_invalid_veb_frequency"] += 1
            period_diagnostics[f"rejected_invalid_veb_frequency_{vt}"] += 1
            continue
        if idx not in s4_no_s2_qual_main:
            alias_ratio = period_ratio(row.period * TDB_TO_TCB_PERIOD_FACTOR, 1.0 / freq, tol, True)
            if alias_ratio == 0.5:
                period_diagnostics["rejected_half_period_alias_0.5x"] += 1
                period_diagnostics[f"rejected_half_period_alias_0.5x_{vt}"] += 1
            elif alias_ratio == 2.0:
                period_diagnostics["rejected_double_period_alias_2.0x"] += 1
                period_diagnostics[f"rejected_double_period_alias_2.0x_{vt}"] += 1
            else:
                period_diagnostics["rejected_other_period_mismatch"] += 1

    # Intermediate stages without reverse grouping (z2b-comparable form).
    s1_no_reverse = _count_stage_no_reverse_dedup(catalog, cone_matches)
    s3_no_s2_no_reverse = _count_stage_no_reverse_dedup(catalog, s3_no_s2_qual)
    s3_with_s2_no_reverse = _count_stage_no_reverse_dedup(catalog, s3_with_s2_qual) if s2_applied else None

    # Intermediate stages with reverse grouping (tool choice, not preregistered, chosen after seeing DR4 data).
    s1, _s1_unique, s1_ambig_rows, s1_ambig_sids = _count_unique_stage(catalog, cone_matches)
    if s1_ambig_rows:
        match_failures["ambiguous_multi_ztf"] += s1_ambig_rows

    stage_reverse_ambiguity = {
        "S1_unique_1as_match_gaia_g": {
            "ambiguous_rows": s1_ambig_rows,
            "ambiguous_source_ids": len(s1_ambig_sids),
            "provenance": "tool choice, not preregistered, chosen after seeing DR4 data",
        },
    }
    if s2_applied:
        s2, _s2_u, s2_ar, s2_as = _count_unique_stage(catalog, s2_qual)
        stage_reverse_ambiguity["S2_mag_plausibility"] = {
            "ambiguous_rows": s2_ar,
            "ambiguous_source_ids": len(s2_as),
            "provenance": "tool choice, not preregistered, chosen after seeing DR4 data",
        }
    else:
        s2 = None

    s3_no_s2, _s3_u, s3_ar, s3_as = _count_unique_stage(catalog, s3_no_s2_qual)
    stage_reverse_ambiguity["S3_veb_without_S2"] = {
        "ambiguous_rows": s3_ar,
        "ambiguous_source_ids": len(s3_as),
        "provenance": "tool choice, not preregistered, chosen after seeing DR4 data",
    }
    stage_reverse_ambiguity["S4_period_without_S2"] = {
        "ambiguous_rows": s4_ar,
        "ambiguous_source_ids": len(s4_as),
        "provenance": "preregistered final grouping via cat1/calibration/literature_truth.py:select + build:472-485",
    }

    if s2_applied:
        s3_with_s2, _s3w_u, s3w_ar, s3w_as = _count_unique_stage(catalog, s3_with_s2_qual)
        stage_reverse_ambiguity["S3_veb_with_S2"] = {
            "ambiguous_rows": s3w_ar,
            "ambiguous_source_ids": len(s3w_as),
            "provenance": "tool choice, not preregistered, chosen after seeing DR4 data",
        }
        stage_reverse_ambiguity["S4_period_with_S2"] = {
            "ambiguous_rows": s4w_ar,
            "ambiguous_source_ids": len(s4w_as),
            "provenance": "preregistered final grouping via cat1/calibration/literature_truth.py:select + build:472-485 (with exploratory S2)",
        }
    else:
        s3_with_s2 = None

    # M-B sensitivity: count rows whose final S4 outcome flips without TDB_TO_TCB.
    s4_no_s2_no_factor_unique, _nf_ar, _nf_as = _dedup_ambiguous_qualifying(s4_no_s2_no_factor_qual)
    main_s4_no_s2_idxs = set(s4_no_s2_unique)
    no_factor_s4_no_s2_idxs = set(s4_no_s2_no_factor_unique)
    if s2_applied:
        s4_with_s2_no_factor_unique, _nfw_ar, _nfw_as = _dedup_ambiguous_qualifying(s4_with_s2_no_factor_qual)
        main_s4_with_s2_idxs = set(s4_with_s2_unique)
        no_factor_s4_with_s2_idxs = set(s4_with_s2_no_factor_unique)
        s4_with_s2_flips = len(main_s4_with_s2_idxs ^ no_factor_s4_with_s2_idxs)
        s4_with_s2_no_factor_count = len(no_factor_s4_with_s2_idxs)
    else:
        s4_with_s2_flips = None
        s4_with_s2_no_factor_count = None

    tdb_to_tcb_sensitivity = {
        "label": (
            "ZTF HJD time scale unknown (no source found, 2026-12-08); main S4 count keeps "
            "cat1/calibration/literature_truth.py TDB_TO_TCB convention (chosen after seeing DR4 data); "
            "sensitivity counts rows whose S4 outcome flips without TDB_TO_TCB"
        ),
        "status": "no source found",
        "search_date": "2026-12-08",
        "choice_timing": "chosen after seeing DR4 data",
        "main_convention": "literature_truth.TDB_TO_TCB",
        "tdb_to_tcb_factor": TDB_TO_TCB_PERIOD_FACTOR,
        "s4_without_s2_rows_flipped": len(main_s4_no_s2_idxs ^ no_factor_s4_no_s2_idxs),
        "s4_without_s2_gained_without_factor": len(no_factor_s4_no_s2_idxs - main_s4_no_s2_idxs),
        "s4_without_s2_lost_without_factor": len(main_s4_no_s2_idxs - no_factor_s4_no_s2_idxs),
        "s4_without_s2_pre_dedup_rows_flipped": len(s4_no_s2_qual_main ^ set(s4_no_s2_no_factor_qual)),
        "s4_without_s2_count_with_factor": len(main_s4_no_s2_idxs),
        "s4_without_s2_count_without_factor": len(no_factor_s4_no_s2_idxs),
        "s4_with_s2_rows_flipped": s4_with_s2_flips,
        "s4_with_s2_count_without_factor": s4_with_s2_no_factor_count,
    }

    strict_sens = _evaluate_strict_pre_veto_sensitivity(
        catalog, hits_by_index, veb,
        s2_applied=s2_applied, active_window=active_window, mag_band=mag_band,
        tol=tol, allow_aliases=allow_aliases,
    )
    strict_sens["delta_vs_primary"] = {
        "S1": sum(strict_sens["stages"]["S1_unique_1as_match_gaia_g"]["both"].values()) - sum(s1["both"].values()),
        "S3_without_S2": (
            sum(strict_sens["stages"]["S3_veb_without_S2"]["both"].values()) - sum(s3_no_s2["both"].values())
        ),
        "S4_without_S2": (
            sum(strict_sens["stages"]["S4_period_without_S2"]["both"].values()) - sum(s4_no_s2["both"].values())
        ),
    }

    stage_provenance = {
        "S0_raw_eb_rmag": "tool choice, not preregistered, chosen after seeing DR4 data",
        "S1_per_cone_no_reverse_dedup_gaia_g": (
            "preregistered per-cone veto without reverse grouping (z2b-comparable form; "
            "docs/LITERATURE_TRUTH.md:50; stage order is a tool choice, not preregistered, chosen after seeing DR4 data)"
        ),
        "S1_unique_1as_match_gaia_g": (
            "tool choice, not preregistered, chosen after seeing DR4 data "
            "(S1 reverse grouping is not defined by cat1/calibration/literature_truth.py)"
        ),
        "S2_mag_plausibility": (
            "tool choice, not preregistered, chosen after seeing DR4 data "
            "(no preregistered ZTF magnitude window; S2 reverse grouping not defined by literature_truth.py)"
        ),
        "S3_veb_no_reverse_dedup_without_S2": (
            "z2b-comparable form without reverse grouping "
            "(stage order is a tool choice, not preregistered, chosen after seeing DR4 data)"
        ),
        "S3_veb_without_S2": (
            "tool choice, not preregistered, chosen after seeing DR4 data "
            "(S3 reverse grouping is not defined by cat1/calibration/literature_truth.py)"
        ),
        "S4_period_without_S2": (
            "preregistered final grouping via cat1/calibration/literature_truth.py:select + build:472-485 "
            "(S2 not applied; S5-S8 not applied)"
        ),
        "S3_veb_no_reverse_dedup_with_S2": (
            "z2b-comparable form without reverse grouping with exploratory S2 "
            "(tool choice, not preregistered, chosen after seeing DR4 data)"
        ),
        "S3_veb_with_S2": (
            "tool choice, not preregistered, chosen after seeing DR4 data "
            "(S3 reverse grouping and exploratory S2 are not defined by literature_truth.py)"
        ),
        "S4_period_with_S2": (
            "preregistered final grouping via cat1/calibration/literature_truth.py:select + build:472-485 "
            "with exploratory S2 window (S2 window not preregistered)"
        ),
    }

    not_applied_stages = {
        "S5_shape": "not applied / not applicable (no ZTF width or morphology cut)",
        "S6_timing": "not applied / not applicable (no ZTF width or epoch/period errors; HJD time scale undocumented)",
        "S7_candidate_exclusion": "not applied / not applicable (Z3 count probe only)",
        "S8_catalogue_dedup": "not applied / not applicable (single-catalogue ZTF probe)",
    }
    provisional = scan_status == "partial_scan_not_a_count"
    epoch_prov = build_target_epoch_provenance(target_epoch, emitted_sensitivity_epochs)
    return {
        "scan_status": scan_status,
        "provisional": provisional,
        "provisional_reason": (
            "Partial or unpinned GaiaSource/VEB scan cannot establish complete neighbour coverage; "
            "S1 uniqueness is softer than on complete data and counts must not be extrapolated."
        ) if provisional else None,
        "policy": {
            "match_radius_arcsec": policy["match_radius_arcsec"],
            "period_relative_tolerance": tol,
            "allow_half_double_aliases": allow_aliases,
            "target_epoch": float(target_epoch),
            "target_epoch_provenance": epoch_prov["summary"],
            "s1_semantics_rule": (
                "per-cone veto from docs/LITERATURE_TRUTH.md:50 (GaiaMatch.match:317-326); "
                "S1-S3 reverse grouping and stage order are a tool choice, not preregistered, chosen after seeing DR4 data; "
                "only final S4 grouping is preregistered (produced by calling cat1/calibration/literature_truth.py:select + build:472-485)"
            ),
            "period_time_scale_rule": (
                "no source found for ZTF HJD time scale (2026-12-08, chosen after seeing DR4 data); "
                "main S4 keeps cat1/calibration/literature_truth.py TDB_TO_TCB convention and reports "
                "S4 flips without the factor under tdb_to_tcb_period_scale_sensitivity"
            ),
            "stages_cumulative": False,
            "s2_applied": s2_applied,
            "s2_status": s2_status,
            "s2_mag_band": mag_band if s2_applied else None,
            "s2_window": list(active_window) if active_window is not None else None,
        },
        "s0_mag_band": f"{S0_MAG_BAND} (<= {ZTF_MISSING_MAG_SENTINEL:g} treated as missing; Chen 2020 reliable r > 12.5 mag)",
        "purity_disclosure": EB_TYPE_PROVENANCE["purity_disclosure"],
        "types_present": list(present_types),
        "stage_provenance": stage_provenance,
        "stages": {
            "S0_raw_eb_rmag": s0,
            "S1_per_cone_no_reverse_dedup_gaia_g": s1_no_reverse,
            "S1_unique_1as_match_gaia_g": s1,
            "S2_mag_plausibility": s2,
            "S3_veb_no_reverse_dedup_without_S2": s3_no_s2_no_reverse,
            "S3_veb_without_S2": s3_no_s2,
            "S4_period_without_S2": s4_no_s2,
            "S3_veb_no_reverse_dedup_with_S2": s3_with_s2_no_reverse,
            "S3_veb_with_S2": s3_with_s2,
            "S4_period_with_S2": s4_with_s2,
            "S5_shape": None,
            "S6_timing": None,
            "S7_candidate_exclusion": None,
            "S8_catalogue_dedup": None,
        },
        "not_applied_stages": not_applied_stages,
        "match_failures": dict(sorted(match_failures.items())),
        "period_diagnostics": dict(sorted(period_diagnostics.items())),
        "reference_select_counts_without_s2": ref_select_counts_no_s2,
        "reference_select_counts_with_s2": ref_select_counts_with_s2,
        "multi_ztf_rows_same_gaia_id_in_s1": len(s1_ambig_sids),
        "stage_reverse_ambiguity": stage_reverse_ambiguity,
        "tdb_to_tcb_period_scale_sensitivity": tdb_to_tcb_sensitivity,
        "strict_pre_veto_reverse_ambiguity_sensitivity": strict_sens,
        "s4_without_s2_distinct_source_ids": len(s4_no_s2_source_ids),
        "s4_with_s2_distinct_source_ids": len(s4_with_s2_source_ids) if s2_applied else None,
    }


def format_stage_table(evaluation):
    """Render a readable Markdown-compatible stage table with explicit provenance and non-cumulative notice."""
    stages = evaluation["stages"]
    policy = evaluation["policy"]
    s2_status = policy["s2_status"]
    tol = policy["period_relative_tolerance"]
    alias_text = "with half/double aliases" if policy["allow_half_double_aliases"] else "no aliases"
    radius = policy["match_radius_arcsec"]
    epoch = policy["target_epoch"]
    not_applied = evaluation.get("not_applied_stages", {})

    lines = []
    if evaluation.get("provisional") or evaluation.get("scan_status") == "partial_scan_not_a_count":
        lines.append(
            f"WARNING: scan_status=partial_scan_not_a_count (provisional only; unscanned GaiaSource "
            f"neighbours missing; do not extrapolate counts). target_epoch={epoch:g}."
        )
    else:
        lines.append(
            f"scan_status={evaluation.get('scan_status', 'complete_full_scan')}, "
            f"target_epoch={epoch:g} (ZTF truth purity: EW 95.6%, EA 84.3%, Chen et al. 2020 Table 4)."
        )
    lines.append(
        "Note: Stages are NOT cumulative. Reverse-ambiguity grouping at S1-S3 and intermediate stage order are a "
        "tool choice (not preregistered, chosen after seeing DR4 data) evaluated per stage, so preregistered "
        "final S4 (called via cat1/calibration/literature_truth.py:select) can exceed reverse-grouped S1 or S3. "
        "S1 and S3 are also shown without reverse grouping in z2b-comparable form."
    )
    lines.extend([
        "| Stage | Type | " + " | ".join(BAND_COLUMNS) + " | total |",
        "| --- | --- | " + " | ".join("---:" for _ in BAND_COLUMNS) + " | ---: |",
    ])
    ordered = (
        (
            f"S0 raw EB rows (ZTF {S0_MAG_BAND}; tool choice, not preregistered)",
            stages["S0_raw_eb_rmag"],
            "not applied",
        ),
        (
            f"S1 per-cone {radius:g} arcsec match at epoch {epoch:g}, no reverse grouping (Gaia G; z2b-comparable)",
            stages["S1_per_cone_no_reverse_dedup_gaia_g"],
            "not applied",
        ),
        (
            f"S1 reverse-grouped {radius:g} arcsec match at epoch {epoch:g} (Gaia G; tool choice, not preregistered)",
            stages["S1_unique_1as_match_gaia_g"],
            "not applied",
        ),
        (
            f"S2 magnitude plausibility ({s2_status}; tool choice, not preregistered)",
            stages["S2_mag_plausibility"],
            "not applied",
        ),
        (
            "S3 in VariEclipsingBinary, no reverse grouping (without S2; z2b-comparable)",
            stages["S3_veb_no_reverse_dedup_without_S2"],
            "not applied",
        ),
        (
            "S3 in VariEclipsingBinary, reverse-grouped (without S2; tool choice, not preregistered)",
            stages["S3_veb_without_S2"],
            "not applied",
        ),
        (
            f"S4 period agrees {tol:g} {alias_text} (without S2; preregistered final grouping via literature_truth)",
            stages["S4_period_without_S2"],
            "not applied",
        ),
        (
            f"S3 in VariEclipsingBinary, no reverse grouping (with S2: {s2_status}; z2b-comparable)",
            stages["S3_veb_no_reverse_dedup_with_S2"],
            "not applied",
        ),
        (
            f"S3 in VariEclipsingBinary, reverse-grouped (with S2: {s2_status}; tool choice, not preregistered)",
            stages["S3_veb_with_S2"],
            "not applied",
        ),
        (
            f"S4 period agrees {tol:g} {alias_text} (with S2: {s2_status}; preregistered final grouping via literature_truth)",
            stages["S4_period_with_S2"],
            "not applied",
        ),
        (f"S5 shape / morphology ({not_applied.get('S5_shape', 'not applied / not applicable')})", stages.get("S5_shape"), "not applied / not applicable"),
        (f"S6 timing screen ({not_applied.get('S6_timing', 'not applied / not applicable')})", stages.get("S6_timing"), "not applied / not applicable"),
        (f"S7 candidate exclusion ({not_applied.get('S7_candidate_exclusion', 'not applied / not applicable')})", stages.get("S7_candidate_exclusion"), "not applied / not applicable"),
        (f"S8 cross-catalogue dedup ({not_applied.get('S8_catalogue_dedup', 'not applied / not applicable')})", stages.get("S8_catalogue_dedup"), "not applied / not applicable"),
    )
    for label, counts, na_cell in ordered:
        if counts is None:
            cells = " | ".join([na_cell] * (len(BAND_COLUMNS) + 1))
            lines.append(f"| {label} | both | {cells} |")
            continue
        for vt in ("EA", "EW", "both"):
            vals = [counts[vt][b] for b in BAND_COLUMNS]
            lines.append(f"| {label} | {vt} | " + " | ".join(f"{v:,}" for v in vals) + f" | {sum(vals):,} |")
    return "\n".join(lines)


def _s1_matched_map(catalog, hits_by_index):
    """Return {ztf_row_index: gaia_source_id} using the shared S1 reverse-ambiguity resolver."""
    s1_matches, _failures, _ambig = _resolve_s1_matches(catalog, hits_by_index)
    return {idx: sid for idx, (sid, _g_mag) in s1_matches.items()}


def _compute_s1_diff(catalog, primary_hits, primary_eval, sens_hits, sens_eval):
    """Quantify S1 and S4 changes between the primary target epoch and a sensitivity epoch."""
    p_map = _s1_matched_map(catalog, primary_hits)
    s_map = _s1_matched_map(catalog, sens_hits)
    p_keys = set(p_map)
    s_keys = set(s_map)
    gained = len(s_keys - p_keys)
    lost = len(p_keys - s_keys)
    changed_id = sum(1 for idx in (p_keys & s_keys) if p_map[idx] != s_map[idx])
    p_s4 = sum(primary_eval["stages"]["S4_period_without_S2"]["both"].values())
    s_s4 = sum(sens_eval["stages"]["S4_period_without_S2"]["both"].values())
    return {
        "primary_target_epoch": primary_eval["policy"]["target_epoch"],
        "sensitivity_target_epoch": sens_eval["policy"]["target_epoch"],
        "primary_s1_count": len(p_map),
        "sensitivity_s1_count": len(s_map),
        "s1_gained": gained,
        "s1_lost": lost,
        "s1_changed_gaia_id": changed_id,
        "s1_changed_total": gained + lost + changed_id,
        "primary_s4_without_s2_count": p_s4,
        "sensitivity_s4_without_s2_count": s_s4,
        "s4_without_s2_delta": s_s4 - p_s4,
    }


def _canonicalize_gcs_manifest(manifest, *, label):
    """Validate and canonicalize an explicit cloud manifest (dict of pins or sequence of gs:// URIs)."""
    pins = {}
    if isinstance(manifest, dict):
        for raw_u, raw_pin in manifest.items():
            u = str(raw_u)
            if not u.startswith("gs://"):
                u = f"gs://{u}"
            if u in pins:
                raise ValueError(f"Duplicate {label} manifest URI: {u}")
            pins[u] = _parse_pin_value(raw_pin, label=u)
        return set(pins), pins
    seen = set()
    for raw_u in manifest:
        u = str(raw_u)
        if not u.startswith("gs://"):
            u = f"gs://{u}"
        if u in seen:
            raise ValueError(f"Duplicate {label} manifest URI: {u}")
        seen.add(u)
    return seen, pins


def _merge_pin(base_pin, extra_pin, *, label):
    merged = dict(base_pin or {})
    for key, val in (extra_pin or {}).items():
        if key in merged and merged[key] != val:
            raise ValueError(f"Conflicting {key} pin for {label}: {merged[key]!r} != {val!r}")
        merged[key] = val
    return merged


def _collect_checked_archive_entries(index_obj, product, manifest, expected_count):
    by_path = {}
    for entries in index_obj.regions.values():
        for entry in entries:
            full_uri = f"{index_obj.root}/{entry.path}"
            if full_uri in by_path:
                raise ValueError(f"Duplicate {product} archive entry: {full_uri}")
            by_path[full_uri] = entry
    ordered_uris = sorted(by_path)
    if not ordered_uris:
        raise ValueError(f"No {product} parquet files found in staged Archive")
    if manifest is not None:
        exp_set, exp_pins = _canonicalize_gcs_manifest(manifest, label=product)
        if set(ordered_uris) != exp_set:
            raise ValueError(f"{product} Archive inventory does not match explicit manifest: archive={len(ordered_uris)}, manifest={len(exp_set)}")
        for uri, pin in exp_pins.items():
            if pin.get("md5") and pin["md5"] != by_path[uri].md5:
                raise ValueError(f"{product} MD5 mismatch against manifest for {uri}")
    if expected_count is not None and len(ordered_uris) != expected_count:
        raise ValueError(f"{product} file count mismatch: expected {expected_count}, got {len(ordered_uris)}")
    return ordered_uris, by_path


def _verify_cloud_inventory(*, store, code_hash, resolved_gcs_prefix, safe_ckpt_dir,
                            limit_files, sample_files, expected_gaia_files, gaia_manifest,
                            expected_veb_files, veb_manifest, inventory_workers,
                            checkpoint_files, checkpoint_seconds, progress_seconds, cat_batch_size):
    """Verify staged GaiaSource and VariEclipsingBinary inventory in parallel with create-only part checkpoints."""
    t_inv_start = time.perf_counter()
    archive = fetch_bucket.Archive(store, f"gs://{ESA_STAGING}")
    local_inv_dir = safe_ckpt_dir / "inventory"
    local_inv_dir.mkdir(parents=True, exist_ok=True)
    use_bulk_meta = isinstance(store, GcloudStagingStore)

    with ThreadPoolExecutor(max_workers=inventory_workers, thread_name_prefix="ztf-inv") as pool:
        f_g, f_v, f_r = (
            pool.submit(archive.index, "GaiaSource"),
            pool.submit(archive.index, "VariEclipsingBinary"),
            pool.submit(_list_gcs_inventory_parts, resolved_gcs_prefix),
        )
        gaia_index, veb_index, remote_part_uris = f_g.result(), f_v.result(), f_r.result()
        pin_gaia_count = PINNED_GAIA_SOURCE_FILE_COUNT if expected_gaia_files is None else expected_gaia_files
        all_gaia_files, gaia_entries = _collect_checked_archive_entries(gaia_index, "GaiaSource", gaia_manifest, pin_gaia_count)
        selected_gaia_files, selection_mode = select_gaia_files(all_gaia_files, limit_files=limit_files, sample_files=sample_files)
        veb_paths, veb_entries = _collect_checked_archive_entries(veb_index, "VariEclipsingBinary", veb_manifest, expected_veb_files)

        def _fetch_single_live_meta(uri):
            meta = _describe_gcs_object(uri, allow_missing=True)
            return {} if meta is None else {uri: meta}

        meta_futs = {}
        if use_bulk_meta:
            if len(selected_gaia_files) > 1:
                meta_futs["GaiaSource"] = pool.submit(_list_gcs_objects_json, f"{gaia_index.root}/data/**")
            elif selected_gaia_files:
                meta_futs["GaiaSource"] = pool.submit(_fetch_single_live_meta, selected_gaia_files[0])
            if len(veb_paths) > 1:
                meta_futs["VariEclipsingBinary"] = pool.submit(_list_gcs_objects_json, f"{veb_index.root}/data/**")
            elif veb_paths:
                meta_futs["VariEclipsingBinary"] = pool.submit(_fetch_single_live_meta, veb_paths[0])

        code_prefix = code_hash[:16]

        def _is_stale_code_filename(fname):
            m = _INVENTORY_PART_RE.fullmatch(fname)
            return bool(m and m.group(2) is not None and m.group(2) != code_prefix)

        local_part_paths = [lp for lp in sorted(local_inv_dir.glob("*.json")) if not lp.is_symlink() and lp.is_file()]
        all_part_names = {Path(u).name for u in remote_part_uris} | {lp.name for lp in local_part_paths}
        next_part_num = max(
            (int(m.group(1)) for f in all_part_names if (m := _INVENTORY_PART_RE.fullmatch(f))),
            default=0,
        ) + 1

        remote_to_read = []
        skipped_stale_remote = 0
        for u in remote_part_uris:
            if _is_stale_code_filename(Path(u).name):
                skipped_stale_remote += 1
            else:
                remote_to_read.append(u)
        remote_futs = {u: pool.submit(_read_gcs_object_if_exists, u) for u in remote_to_read}
        live_meta_by_product = {}
        for prod, fut in meta_futs.items():
            meta_map = fut.result()
            store.set_prefetched_meta(meta_map)
            live_meta_by_product[prod] = meta_map

        remote_parts = {Path(u).name: (u, raw) for u, fut in remote_futs.items() if (raw := fut.result()) is not None}
        local_parts = {}
        skipped_stale_local = 0
        for lp in local_part_paths:
            if _is_stale_code_filename(lp.name):
                skipped_stale_local += 1
            else:
                local_parts[lp.name] = (str(lp), lp.read_bytes())
        if skipped_stale_remote or skipped_stale_local:
            print(
                f"[inventory] skipped_stale_code_parts remote={skipped_stale_remote} local={skipped_stale_local} "
                f"code_prefix={code_prefix}",
                flush=True,
            )

        def _verify_product(product, idx_obj, entries_by_path, target_uris, prod_sel_mode):
            nonlocal next_part_num
            t_prod = time.perf_counter()
            idx_rows = [[u, int(e.size), str(e.md5)] for u, e in sorted(entries_by_path.items())]
            inv_config = {
                "product": product, "archive_root": idx_obj.root, "code_sha256": code_hash, "selection_mode": prod_sel_mode,
                "index_sha256": hashlib.sha256(json.dumps(idx_rows, separators=(",", ":")).encode("utf-8")).hexdigest(),
            }
            selected_set, live_meta = set(target_uris), live_meta_by_product.get(product)
            verified_pins, conflicting_uris, accepted_remote = {}, set(), set()
            parts_reused = parts_rejected = 0
            rejected_reasons = []

            def _try_accept(fname, source, raw, *, is_remote):
                nonlocal parts_reused, parts_rejected
                m = _INVENTORY_PART_RE.fullmatch(fname)
                if m and hashlib.sha256(raw).hexdigest()[:16] == m.group(3):
                    try:
                        p0 = json.loads(raw.decode("utf-8"), parse_constant=_reject_nonfinite)
                        other = p0.get("config", {}).get("product") if isinstance(p0, dict) and isinstance(p0.get("config"), dict) else None
                        if other in ("GaiaSource", "VariEclipsingBinary") and other != product:
                            return
                    except (UnicodeDecodeError, ValueError):
                        pass
                try:
                    entries = validate_inventory_part(
                        raw, fname, inv_config, entries_by_path, selected_set=selected_set, live_meta=live_meta, source=source,
                    )
                except (UnicodeDecodeError, ValueError) as exc:
                    parts_rejected += 1
                    rejected_reasons.append(str(exc))
                    print(f"[inventory] product={product} rejected_part={fname} reason={exc}", flush=True)
                    return
                if is_remote:
                    accepted_remote.add(fname)
                    if not (local_inv_dir / fname).exists():
                        _write_bytes_atomic(local_inv_dir / fname, raw)
                else:
                    try:
                        pool.submit(_publish_inventory_part_gcs, f"{resolved_gcs_prefix}/inventory/{fname}", raw, m.group(3)).result()
                    except Exception as exc:
                        parts_rejected += 1
                        rejected_reasons.append(f"local-only upload failed for {fname}: {exc}")
                        return
                conflict = False
                for u, pin in entries.items():
                    if u in verified_pins and verified_pins[u] != pin:
                        conflicting_uris.add(u)
                        conflict = True
                    elif u not in conflicting_uris:
                        verified_pins[u] = pin
                if conflict:
                    parts_rejected += 1
                    rejected_reasons.append(f"conflicting pin in {fname}")
                else:
                    parts_reused += 1

            for fname in sorted(remote_parts):
                _try_accept(fname, remote_parts[fname][0], remote_parts[fname][1], is_remote=True)
            for fname in sorted(local_parts):
                if fname in remote_parts:
                    if local_parts[fname][1] != remote_parts[fname][1] and fname in accepted_remote:
                        parts_rejected += 1
                        rejected_reasons.append(f"local cache disagrees with remote part {fname}")
                        _write_bytes_atomic(local_inv_dir / fname, remote_parts[fname][1])
                    continue
                _try_accept(fname, local_parts[fname][0], local_parts[fname][1], is_remote=False)
            for u in conflicting_uris:
                verified_pins.pop(u, None)

            files_reused = len(verified_pins)
            uncached = [u for u in target_uris if u not in verified_pins]
            total_files, parts_written, pending_flush = len(target_uris), 0, {}
            last_flush = last_progress = time.monotonic()
            print(f"[inventory] product={product} start done={files_reused}/{total_files} reused={files_reused} "
                  f"parts_reused={parts_reused} parts_rejected={parts_rejected} workers={inventory_workers} "
                  f"elapsed_s={time.perf_counter() - t_inv_start:.1f}", flush=True)

            def _flush_pending():
                nonlocal next_part_num, parts_written, last_flush
                if not pending_flush:
                    return
                fname, part_sha, raw = _serialize_inventory_part(next_part_num, inv_config, pending_flush)
                pool.submit(_publish_inventory_part_gcs, f"{resolved_gcs_prefix}/inventory/{fname}", raw, part_sha).result()
                _write_bytes_atomic(local_inv_dir / fname, raw)
                next_part_num += 1
                parts_written += 1
                pending_flush.clear()
                last_flush = time.monotonic()

            batch_sz = min(cat_batch_size, checkpoint_files) if (use_bulk_meta and live_meta is not None) else 1
            batch_iter = iter([uncached[i:i + batch_sz] for i in range(0, len(uncached), batch_sz)])

            def _verify_batch(batch_uris):
                if use_bulk_meta and live_meta is not None and len(batch_uris) >= 2:
                    store.prefetch_small_batch([f"{u}.json" for u in batch_uris], fetch_bucket.MAX_FILE_RECEIPT)
                return [
                    (u, {"mode": "gcs", "generation": v.generation, "md5": v.md5, "bytes": v.size})
                    for u in batch_uris for v in (archive.verify(product, entries_by_path[u]),)
                ]

            done_futs = set()
            in_flight = {pool.submit(_verify_batch, b) for _, b in zip(range(inventory_workers), batch_iter)}
            try:
                while in_flight:
                    now = time.monotonic()
                    wait_s = max(INVENTORY_WAIT_MIN_SECONDS, min(
                        progress_seconds - (now - last_progress),
                        checkpoint_seconds - (now - last_flush) if pending_flush else progress_seconds,
                    ))
                    done_futs, in_flight = wait_futures(in_flight, timeout=wait_s, return_when=FIRST_COMPLETED)
                    first_exc = None
                    for fut in done_futs:
                        try:
                            for uri, pin in fut.result():
                                verified_pins[uri] = pending_flush[uri] = pin
                        except BaseException as exc:
                            if first_exc is None:
                                first_exc = exc
                            continue
                        if first_exc is None and len(pending_flush) >= checkpoint_files:
                            _flush_pending()
                    done_futs = set()
                    if first_exc is not None:
                        raise first_exc
                    now = time.monotonic()
                    if len(pending_flush) >= checkpoint_files or (pending_flush and (now - last_flush) >= checkpoint_seconds):
                        _flush_pending()
                    while len(in_flight) < inventory_workers and (nxt := next(batch_iter, None)) is not None:
                        in_flight.add(pool.submit(_verify_batch, nxt))
                    now = time.monotonic()
                    if (now - last_progress) >= progress_seconds:
                        done_n = len(verified_pins)
                        print(f"[inventory] product={product} progress done={done_n}/{total_files} reused={files_reused} "
                              f"verified={done_n - files_reused} parts_written={parts_written} "
                              f"elapsed_s={time.perf_counter() - t_inv_start:.1f}", flush=True)
                        last_progress = now
            except BaseException:
                for fut in in_flight:
                    fut.cancel()
                for fut in done_futs | in_flight:
                    if fut.done() and not fut.cancelled():
                        try:
                            if fut.exception() is None:
                                for uri, pin in fut.result():
                                    verified_pins[uri] = pending_flush[uri] = pin
                        except BaseException:
                            pass
                if pending_flush:
                    try:
                        _flush_pending()
                    except Exception as flush_exc:
                        print(f"[inventory] product={product} flush_on_error_failed reason={flush_exc}", flush=True)
                raise

            _flush_pending()
            print(f"[inventory] product={product} done={total_files}/{total_files} reused={files_reused} "
                  f"verified={total_files - files_reused} parts_reused={parts_reused} parts_written={parts_written} "
                  f"elapsed_s={time.perf_counter() - t_inv_start:.1f}", flush=True)
            return {u: verified_pins[u] for u in target_uris}, {
                "files_total": total_files, "files_reused": files_reused, "files_verified": total_files - files_reused,
                "parts_reused": parts_reused, "parts_written": parts_written, "parts_rejected": parts_rejected,
                "rejected_reasons": rejected_reasons[:10], "wall_seconds": round(time.perf_counter() - t_prod, 3),
            }

        selected_file_pins, gaia_stats = _verify_product("GaiaSource", gaia_index, gaia_entries, selected_gaia_files, selection_mode)
        veb_file_pins, veb_stats = _verify_product("VariEclipsingBinary", veb_index, veb_entries, veb_paths, f"all_{len(veb_paths)}")

    closure_files = code_version_files()
    inv_stats = {
        "code_sha256": code_hash,
        "code_version_file_count": len(closure_files),
        "code_version_files_sha256": hashlib.sha256("\n".join(closure_files).encode("utf-8")).hexdigest(),
        "inventory_workers": inventory_workers, "inventory_wall_seconds": round(time.perf_counter() - t_inv_start, 3),
        "gaia": gaia_stats, "veb": veb_stats,
        "total_files": gaia_stats["files_total"] + veb_stats["files_total"],
        "total_files_reused": gaia_stats["files_reused"] + veb_stats["files_reused"],
        "total_files_verified": gaia_stats["files_verified"] + veb_stats["files_verified"],
        "total_parts_reused": gaia_stats["parts_reused"] + veb_stats["parts_reused"],
        "total_parts_written": gaia_stats["parts_written"] + veb_stats["parts_written"],
        "total_parts_rejected": gaia_stats["parts_rejected"] + veb_stats["parts_rejected"],
        "parts_skipped_stale_code_remote": skipped_stale_remote,
        "parts_skipped_stale_code_local": skipped_stale_local,
    }
    return all_gaia_files, selected_gaia_files, selection_mode, selected_file_pins, veb_paths, veb_file_pins, inv_stats


def run_probe(*, ztf_local_path=None, expected_md5=ZTF_EXPECTED_MD5, expected_rows=ZTF_EXPECTED_ROWS,
              gaia_files=None, expected_gaia_files=None, gaia_manifest=None, gaia_generations=None,
              veb_files=None, expected_veb_files=None, expected_veb_rows=None, veb_manifest=None,
              veb_generations=None,
              use_gcs=True, limit_files=None, sample_files=None,
              workers=DEFAULT_WORKERS, veb_workers=DEFAULT_VEB_WORKERS,
              inventory_workers=DEFAULT_INVENTORY_WORKERS, inventory_only=False,
              inventory_checkpoint_files=INVENTORY_CHECKPOINT_FILES,
              inventory_checkpoint_seconds=INVENTORY_CHECKPOINT_SECONDS,
              inventory_progress_seconds=INVENTORY_PROGRESS_INTERVAL_SECONDS,
              inventory_cat_batch_size=INVENTORY_CAT_BATCH_SIZE,
              checkpoint_dir=DEFAULT_CHECKPOINT_DIR,
              checkpoint_gcs_prefix=None,
              target_epoch=DEFAULT_TARGET_EPOCH, sensitivity_epochs=SENSITIVITY_TARGET_EPOCHS,
              mag_window=None, mag_band=S0_MAG_BAND, mag_window_label=None,
              proposal_path=literature_truth.PROPOSAL, staging_store=None):
    """Execute the ZTF Z3 count pipeline with durable create-only checkpoints and verified pinned inputs."""
    t_total_start = time.perf_counter()

    # Phase 0: Validate execution mode, arguments, and ALL local paths BEFORE any I/O or cloud call.
    if type(use_gcs) is not bool:
        raise ValueError(f"use_gcs must be bool, got {use_gcs!r}")
    if type(workers) is not int or workers <= 0:
        raise ValueError(f"workers must be a positive int, got {workers!r}")
    if type(veb_workers) is not int or veb_workers <= 0:
        raise ValueError(f"veb_workers must be a positive int, got {veb_workers!r}")
    if type(inventory_workers) is not int or not (1 <= inventory_workers <= MAX_INVENTORY_WORKERS):
        raise ValueError(
            f"inventory_workers must be an int in [1, {MAX_INVENTORY_WORKERS}], got {inventory_workers!r}"
        )
    if type(inventory_only) is not bool:
        raise ValueError(f"inventory_only must be bool, got {inventory_only!r}")
    if inventory_only and not use_gcs:
        raise ValueError("inventory_only requires cloud mode (use_gcs=True)")
    if type(inventory_checkpoint_files) is not int or inventory_checkpoint_files <= 0:
        raise ValueError(f"inventory_checkpoint_files must be a positive int, got {inventory_checkpoint_files!r}")
    if (isinstance(inventory_checkpoint_seconds, bool)
            or not isinstance(inventory_checkpoint_seconds, (int, float))
            or not math.isfinite(inventory_checkpoint_seconds) or inventory_checkpoint_seconds <= 0):
        raise ValueError(f"inventory_checkpoint_seconds must be positive finite, got {inventory_checkpoint_seconds!r}")
    if (isinstance(inventory_progress_seconds, bool)
            or not isinstance(inventory_progress_seconds, (int, float))
            or not math.isfinite(inventory_progress_seconds) or inventory_progress_seconds <= 0):
        raise ValueError(f"inventory_progress_seconds must be positive finite, got {inventory_progress_seconds!r}")
    if type(inventory_cat_batch_size) is not int or inventory_cat_batch_size <= 0:
        raise ValueError(f"inventory_cat_batch_size must be a positive int, got {inventory_cat_batch_size!r}")
    if mag_band not in ("rmag", "gmag"):
        raise ValueError(f"Unsupported ZTF magnitude band: {mag_band!r}")
    if limit_files is not None and sample_files is not None:
        raise ValueError("Specify at most one of --limit-files and --sample-files")
    resolved_gcs_prefix = release_prefix(checkpoint_gcs_prefix) if checkpoint_gcs_prefix is not None else None
    if use_gcs and resolved_gcs_prefix is None:
        raise ValueError(
            f"Cloud runs require checkpoint_gcs_prefix under gs://{BUCKET}/v1_release/ (AGENTS rule 22)"
        )
    safe_ckpt_dir = Path(_check_safe_local_path(
        checkpoint_dir, must_exist=False, allow_dir=True, label="checkpoint_dir",
    ))
    primary_epoch, resolved_sens_epochs, all_epochs = resolve_probe_epochs(target_epoch, sensitivity_epochs)
    primary_key = _epoch_key(primary_epoch)

    if not use_gcs:
        if ztf_local_path is None or gaia_files is None or veb_files is None:
            raise ValueError(
                "Offline mode (use_gcs=False) requires explicit local ztf_local_path, gaia_files, and veb_files"
            )
        canonical_ztf_path = _check_safe_local_path(
            ztf_local_path, expected_suffixes={".zip"}, must_exist=True, label="ZTF Table2 archive",
        )
        all_gaia_files = _canonicalize_local_paths(
            gaia_files, expected_suffixes={".parquet"}, label="GaiaSource",
        )
        if not all_gaia_files:
            raise ValueError("No GaiaSource parquet files found")
        if expected_gaia_files is None and gaia_manifest is None:
            raise ValueError("GaiaSource listing must be pinned via expected_gaia_files or gaia_manifest")
        gaia_manifest_pins = {}
        gaia_inventory_pinned = False
        if gaia_manifest is not None:
            expected_gaia_set, gaia_manifest_pins = _canonicalize_local_manifest(
                gaia_manifest, expected_suffixes={".parquet"}, label="GaiaSource",
            )
            if set(all_gaia_files) != expected_gaia_set:
                raise ValueError(
                    f"GaiaSource listing does not match pinned manifest: "
                    f"listed={len(all_gaia_files)}, manifest={len(expected_gaia_set)}"
                )
            gaia_inventory_pinned = True
        if expected_gaia_files is not None and len(all_gaia_files) != expected_gaia_files:
            raise ValueError(
                f"GaiaSource file count mismatch: expected {expected_gaia_files}, got {len(all_gaia_files)}"
            )
        if gaia_generations is not None:
            gen_set, gen_pins = _canonicalize_local_manifest(
                gaia_generations, expected_suffixes={".parquet"}, label="GaiaSource generations",
            )
            missing_gens = [p for p in all_gaia_files if p not in gen_set]
            if missing_gens:
                raise ValueError(f"Missing GaiaSource generation pin for {missing_gens[:3]}")
            for p in all_gaia_files:
                gaia_manifest_pins[p] = _merge_pin(gaia_manifest_pins.get(p), gen_pins[p], label=p)

        veb_paths = _canonicalize_local_paths(
            veb_files, expected_suffixes={".parquet"}, label="VariEclipsingBinary",
        )
        if not veb_paths:
            raise ValueError("No VariEclipsingBinary parquet files found")
        if expected_veb_files is None and expected_veb_rows is None and veb_manifest is None:
            raise ValueError(
                "VariEclipsingBinary listing must be pinned via expected_veb_files, expected_veb_rows, or veb_manifest"
            )
        veb_manifest_pins = {}
        veb_inventory_pinned = False
        if veb_manifest is not None:
            expected_veb_set, veb_manifest_pins = _canonicalize_local_manifest(
                veb_manifest, expected_suffixes={".parquet"}, label="VariEclipsingBinary",
            )
            if set(veb_paths) != expected_veb_set:
                raise ValueError(
                    f"VariEclipsingBinary listing does not match pinned manifest: "
                    f"listed={len(veb_paths)}, manifest={len(expected_veb_set)}"
                )
            veb_inventory_pinned = True
        if expected_veb_files is not None and len(veb_paths) != expected_veb_files:
            raise ValueError(
                f"VariEclipsingBinary file count mismatch: expected {expected_veb_files}, got {len(veb_paths)}"
            )
        if veb_generations is not None:
            vgen_set, vgen_pins = _canonicalize_local_manifest(
                veb_generations, expected_suffixes={".parquet"}, label="VariEclipsingBinary generations",
            )
            missing_vgens = [p for p in veb_paths if p not in vgen_set]
            if missing_vgens:
                raise ValueError(f"Missing VariEclipsingBinary generation pin for {missing_vgens[:3]}")
            for p in veb_paths:
                veb_manifest_pins[p] = _merge_pin(veb_manifest_pins.get(p), vgen_pins[p], label=p)
        selected_gaia_files, selection_mode = select_gaia_files(
            all_gaia_files, limit_files=limit_files, sample_files=sample_files,
        )
        store = None
    else:
        canonical_ztf_path = (
            _check_safe_local_path(
                ztf_local_path, expected_suffixes={".zip"}, must_exist=True, label="ZTF Table2 archive",
            )
            if ztf_local_path is not None else None
        )
        if gaia_files is not None or veb_files is not None:
            raise ValueError(
                "Cloud mode (use_gcs=True) reads GaiaSource and VariEclipsingBinary exclusively through "
                "the verified ESA staging Archive; pass use_gcs=False for explicit local files"
            )
        store = staging_store if staging_store is not None else GcloudStagingStore()

    policy, proposal_sha256 = load_policy(proposal_path)
    code_hash = code_version_sha256()

    # Create local checkpoint directory at the START of run_probe, before any metadata read.
    safe_ckpt_dir.mkdir(parents=True, exist_ok=True)

    inventory_stats = None
    if use_gcs and inventory_only:
        (
            all_gaia_files, selected_gaia_files, selection_mode, selected_file_pins,
            veb_paths, veb_file_pins_input, inventory_stats,
        ) = _verify_cloud_inventory(
            store=store, code_hash=code_hash, resolved_gcs_prefix=resolved_gcs_prefix,
            safe_ckpt_dir=safe_ckpt_dir, limit_files=limit_files, sample_files=sample_files,
            expected_gaia_files=expected_gaia_files, gaia_manifest=gaia_manifest,
            expected_veb_files=expected_veb_files, veb_manifest=veb_manifest,
            inventory_workers=inventory_workers, checkpoint_files=inventory_checkpoint_files,
            checkpoint_seconds=inventory_checkpoint_seconds, progress_seconds=inventory_progress_seconds,
            cat_batch_size=inventory_cat_batch_size,
        )
        return {
            "inventory_only": True,
            "code_sha256": code_hash,
            "proposal_sha256": proposal_sha256,
            "checkpoint_dir": str(safe_ckpt_dir),
            "checkpoint_gcs_prefix": resolved_gcs_prefix,
            "gaia_inventory_pinned": True,
            "veb_inventory_pinned": True,
            "gaia_files_total_available": len(all_gaia_files),
            "gaia_files_selected": len(selected_gaia_files),
            "gaia_selection_mode": selection_mode,
            "veb_files_total": len(veb_paths),
            "selected_file_pins": selected_file_pins,
            "veb_file_pins": veb_file_pins_input,
            "inventory_stats": inventory_stats,
            "value_provenance": VALUE_PROVENANCE,
            "timing": {
                "inventory_wall_seconds": inventory_stats["inventory_wall_seconds"],
                "inventory_workers": inventory_workers,
                "parent_peak_rss_mib": round(current_peak_rss_mib(), 2),
                "total_wall_seconds": round(time.perf_counter() - t_total_start, 3),
            },
        }

    t_ztf = time.perf_counter()
    ztf_generation = None
    if canonical_ztf_path is not None:
        raw_ztf, _ztf_md5, ztf_sha256, ztf_generation = _read_safe_local_bytes(
            canonical_ztf_path, max_bytes=ZTF_SURVEY.limit,
        )
        ztf_source = canonical_ztf_path
    else:
        ztf_meta = _describe_gcs_object(ZTF_URI, allow_missing=False)
        ztf_generation = str(ztf_meta.get("generation", ""))
        ztf_size_raw = str(ztf_meta.get("size", ""))
        ztf_encoding = _meta_field(ztf_meta, "contentEncoding", "content_encoding")
        if (not re.fullmatch(r"[1-9][0-9]*", ztf_generation)
                or not ztf_size_raw.isdecimal()
                or not 0 < int(ztf_size_raw) <= ZTF_SURVEY.limit
                or ztf_encoding not in (None, "identity")):
            raise ValueError(f"Invalid GCS metadata for {ZTF_URI}")
        ztf_size = int(ztf_size_raw)
        raw_ztf = stream_gcs_bytes(f"{ZTF_URI}#{ztf_generation}", project=PROJECT, max_bytes=ztf_size)
        if len(raw_ztf) != ztf_size:
            raise ValueError(f"Byte count mismatch for {ZTF_URI}#{ztf_generation}: {len(raw_ztf)} != {ztf_size}")
        ztf_source = f"{ZTF_URI}#{ztf_generation}"
    catalog = parse_ztf_table2_zip(raw_ztf, expected_md5=expected_md5, expected_rows=expected_rows)
    ztf_load_seconds = time.perf_counter() - t_ztf

    ztf_unit = unit_vectors(
        np.fromiter((r.ra for r in catalog.rows), dtype=np.float64, count=len(catalog.rows)),
        np.fromiter((r.dec for r in catalog.rows), dtype=np.float64, count=len(catalog.rows)),
    )

    if use_gcs:
        (
            all_gaia_files, selected_gaia_files, selection_mode, selected_file_pins,
            veb_paths, veb_file_pins_input, inventory_stats,
        ) = _verify_cloud_inventory(
            store=store, code_hash=code_hash, resolved_gcs_prefix=resolved_gcs_prefix,
            safe_ckpt_dir=safe_ckpt_dir, limit_files=limit_files, sample_files=sample_files,
            expected_gaia_files=expected_gaia_files, gaia_manifest=gaia_manifest,
            expected_veb_files=expected_veb_files, veb_manifest=veb_manifest,
            inventory_workers=inventory_workers, checkpoint_files=inventory_checkpoint_files,
            checkpoint_seconds=inventory_checkpoint_seconds, progress_seconds=inventory_progress_seconds,
            cat_batch_size=inventory_cat_batch_size,
        )
        gaia_inventory_pinned = True
        veb_inventory_pinned = True
    else:
        # Hash/verify ONLY selected local files (never unselected files), after all path/symlink/credential checks.
        selected_file_pins = {}
        for p in selected_gaia_files:
            expected_pin = gaia_manifest_pins.get(p)
            raw_g, g_md5, g_sha256, g_gen = _read_safe_local_bytes(p, expected_pin=expected_pin)
            selected_file_pins[p] = {
                "mode": "local",
                "generation": g_gen,
                "md5": g_md5,
                "sha256": g_sha256,
                "bytes": len(raw_g),
            }
        veb_file_pins_input = veb_manifest_pins

    is_partial_scan = (
        len(selected_gaia_files) < len(all_gaia_files)
        or not gaia_inventory_pinned
        or not veb_inventory_pinned
    )
    scan_completeness = "partial_scan_not_a_count" if is_partial_scan else "complete_full_scan"

    base_config = {
        "ztf_md5": catalog.md5,
        "ztf_eb_rows": len(catalog.rows),
        "eb_types": list(EB_TYPES),
        "match_radius_arcsec": float(policy["match_radius_arcsec"]),
        "target_epoch": primary_epoch,
        "epochs": list(all_epochs),
        "code_sha256": code_hash,
    }

    t_scan = time.perf_counter()
    pool_startup_seconds = 0.0
    gaia_tasks_wall_seconds = 0.0
    file_reports = []
    hits_by_epoch_and_index = {_epoch_key(ep): defaultdict(list) for ep in all_epochs}
    resumed_count = 0
    scanned_count = 0

    def _collect(payload, resumed):
        nonlocal resumed_count, scanned_count
        resumed_count += int(resumed)
        scanned_count += int(not resumed)
        file_reports.append(dict(
            payload["metrics"],
            gaia_path=payload["gaia_path"],
            gaia_generation=payload["config"]["gaia_generation"],
            resumed=resumed,
        ))
        for ep_key, ep_hits in payload["hits_by_epoch"].items():
            target_map = hits_by_epoch_and_index[ep_key]
            for li, sid, g_mag, kn, _g_reason in ep_hits:
                target_map[int(li)].append((int(sid), g_mag, bool(kn)))

    selected_items = [(p, selected_file_pins[p]) for p in selected_gaia_files]
    if workers <= 1 or len(selected_items) == 1 or staging_store is not None:
        t_tasks = time.perf_counter()
        for gaia_path, file_pin in selected_items:
            file_config = dict(
                base_config,
                gaia_generation=str(file_pin["generation"]),
                gaia_md5=str(file_pin["md5"]),
            )
            payload, resumed = scan_one_gaia_file(
                gaia_path,
                ztf_unit=ztf_unit,
                config=file_config,
                checkpoint_dir=safe_ckpt_dir,
                checkpoint_gcs_prefix=resolved_gcs_prefix,
                file_pin=file_pin,
                store=store,
                catalog_size=len(catalog.rows),
            )
            _collect(payload, resumed)
        gaia_tasks_wall_seconds = time.perf_counter() - t_tasks
    else:
        eff_pool = min(workers, len(selected_items))
        ctx = multiprocessing.get_context("spawn")
        with ctx.Pool(
            processes=eff_pool,
            initializer=_init_worker,
            initargs=(ztf_unit, base_config, str(safe_ckpt_dir), resolved_gcs_prefix, use_gcs),
        ) as pool:
            # Warm all spawned workers so one-time pool startup is measured separately from per-file scan time.
            pool.map(_worker_ping, range(eff_pool))
            t_tasks = time.perf_counter()
            pool_startup_seconds = t_tasks - t_scan
            for payload, resumed in pool.imap_unordered(_worker_scan, selected_items, chunksize=1):
                _collect(payload, resumed)
            gaia_tasks_wall_seconds = time.perf_counter() - t_tasks
    file_reports.sort(key=lambda r: r["gaia_path"])
    scan_wall_seconds = time.perf_counter() - t_scan

    t_veb = time.perf_counter()
    veb, veb_stats = load_veb_map(
        veb_paths, use_gcs=use_gcs, workers=veb_workers,
        file_pins=veb_file_pins_input, store=store,
    )
    pin_veb_rows = (
        PINNED_VEB_ROW_COUNT if (use_gcs and expected_veb_rows is None) else expected_veb_rows
    )
    if pin_veb_rows is not None and veb_stats["veb_rows"] != pin_veb_rows:
        raise ValueError(
            f"VariEclipsingBinary row count mismatch: expected {pin_veb_rows}, got {veb_stats['veb_rows']}"
        )
    veb_load_seconds = time.perf_counter() - t_veb

    evaluation = evaluate_stages(
        catalog, hits_by_epoch_and_index[primary_key], veb, policy,
        target_epoch=primary_epoch,
        mag_window=mag_window, mag_band=mag_band, mag_window_label=mag_window_label,
        scan_status=scan_completeness,
        emitted_sensitivity_epochs=resolved_sens_epochs,
    )
    sensitivity_evaluations = {}
    sensitivity_s1_diff = {}
    for ep in resolved_sens_epochs:
        ep_key = _epoch_key(ep)
        sens_eval = (
            evaluation if ep_key == primary_key
            else evaluate_stages(
                catalog, hits_by_epoch_and_index[ep_key], veb, policy,
                target_epoch=ep,
                mag_window=mag_window, mag_band=mag_band, mag_window_label=mag_window_label,
                scan_status=scan_completeness,
                emitted_sensitivity_epochs=resolved_sens_epochs,
            )
        )
        sensitivity_evaluations[ep_key] = sens_eval
        sensitivity_s1_diff[ep_key] = _compute_s1_diff(
            catalog, hits_by_epoch_and_index[primary_key], evaluation,
            hits_by_epoch_and_index[ep_key], sens_eval,
        )
    emitted_epoch_provenance = build_target_epoch_provenance(
        primary_epoch, [float(k) for k in sensitivity_evaluations],
    )
    total_wall_seconds = time.perf_counter() - t_total_start

    per_file_times = [r["wall_seconds"] for r in file_reports]
    per_file_rows = [r["rows"] for r in file_reports]
    per_file_peak_rss = [r["worker_peak_rss_mib"] for r in file_reports]
    mean_file_s = float(np.mean(per_file_times))
    median_file_s = float(np.median(per_file_times))
    total_gaia_files = len(all_gaia_files)
    n_selected = len(selected_gaia_files)
    eff_workers = min(workers, n_selected)

    return {
        "ztf_source": ztf_source,
        "ztf_generation": ztf_generation,
        "ztf_md5": catalog.md5,
        "ztf_total_rows": catalog.total_rows,
        "ztf_eb_rows": len(catalog.rows),
        "ztf_type_counts": catalog.type_counts,
        "ztf_eb_missing_gmag": catalog.missing_gmag,
        "ztf_eb_missing_rmag": catalog.missing_rmag,
        "ztf_eb_missing_gmag_reasons": catalog.missing_gmag_reasons,
        "ztf_eb_missing_rmag_reasons": catalog.missing_rmag_reasons,
        "gaia_missing_g_mag_reasons": {
            "null": sum(r.get("missing_g_mag_reasons", {}).get("null", 0) for r in file_reports),
            "nonfinite": sum(r.get("missing_g_mag_reasons", {}).get("nonfinite", 0) for r in file_reports),
        },
        "type_provenance": EB_TYPE_PROVENANCE,
        "target_epoch_provenance": emitted_epoch_provenance,
        "value_provenance": VALUE_PROVENANCE,
        "proposal_sha256": proposal_sha256,
        "code_sha256": code_hash,
        "scan_completeness": scan_completeness,
        "gaia_inventory_pinned": gaia_inventory_pinned,
        "veb_inventory_pinned": veb_inventory_pinned,
        "gaia_files_total_available": total_gaia_files,
        "gaia_files_selected": n_selected,
        "gaia_selection_mode": selection_mode,
        "gaia_rows_scanned": sum(per_file_rows),
        "checkpoint_dir": str(safe_ckpt_dir),
        "checkpoint_gcs_prefix": resolved_gcs_prefix,
        "checkpoints_resumed": resumed_count,
        "checkpoints_newly_scanned": scanned_count,
        "inventory_stats": inventory_stats,
        "veb_stats": veb_stats,
        "veb_file_pins": veb_stats["veb_file_pins"],
        "timing": {
            "ztf_load_seconds": round(ztf_load_seconds, 3),
            "inventory_wall_seconds": inventory_stats["inventory_wall_seconds"] if inventory_stats else 0.0,
            "inventory_workers": inventory_workers if use_gcs else 0,
            "pool_startup_seconds": round(pool_startup_seconds, 3),
            "gaia_tasks_wall_seconds": round(gaia_tasks_wall_seconds, 3),
            "gaia_scan_wall_seconds": round(scan_wall_seconds, 3),
            "veb_load_seconds": round(veb_load_seconds, 3),
            "total_wall_seconds": round(total_wall_seconds, 3),
            "workers": workers,
            "effective_workers": eff_workers,
            "per_file_wall_mean_seconds": round(mean_file_s, 4),
            "per_file_wall_median_seconds": round(median_file_s, 4),
            "per_file_wall_min_seconds": round(min(per_file_times), 4),
            "per_file_wall_max_seconds": round(max(per_file_times), 4),
            "per_file_rows_mean": round(float(np.mean(per_file_rows)), 1),
            "parent_peak_rss_mib": round(current_peak_rss_mib(), 2),
            "worker_peak_rss_max_mib": round(max(per_file_peak_rss), 2),
            "count_extrapolation_allowed": False,
            "count_extrapolation_note": (
                "Timing extrapolations only; GaiaSource files are sky-ordered and ZTF covers only part of "
                "the sky, so partial-scan survivor counts must never be extrapolated."
            ),
            "extrapolation_denominator_files": n_selected,
            "extrapolation_target_total_files": total_gaia_files,
            "extrapolated_all_files_1worker_seconds": round(mean_file_s * total_gaia_files + ztf_load_seconds + veb_load_seconds, 1),
            "extrapolated_all_files_unit_mean_parallel_seconds": round(
                (mean_file_s * total_gaia_files) / eff_workers + pool_startup_seconds + ztf_load_seconds + veb_load_seconds, 1
            ),
            "extrapolated_all_files_wall_seconds": round(
                (gaia_tasks_wall_seconds / n_selected) * total_gaia_files + pool_startup_seconds + ztf_load_seconds + veb_load_seconds, 1
            ) if resumed_count == 0 else None,
        },
        "file_reports": file_reports,
        "evaluation": evaluation,
        "sensitivity_evaluations": sensitivity_evaluations,
        "sensitivity_s1_diff": sensitivity_s1_diff,
    }


def build_arg_parser():
    """Build the CLI ArgumentParser with all defaults sourced from documented module constants."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit-files", type=int, default=None, help="Scan only the first N sorted GaiaSource files")
    parser.add_argument("--sample-files", type=int, default=None,
                        help="Scan N deterministically evenly spaced GaiaSource files across the full list")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
                        help="Parallel worker processes for GaiaSource files (chosen; to be replaced by probe, rule 26)")
    parser.add_argument("--veb-workers", type=int, default=DEFAULT_VEB_WORKERS,
                        help="Parallel threads for VariEclipsingBinary (chosen; to be replaced by probe, rule 26)")
    parser.add_argument("--inventory-workers", type=int, default=DEFAULT_INVENTORY_WORKERS,
                        help=f"Bounded worker threads for staged inventory verification (default {DEFAULT_INVENTORY_WORKERS}, measured on 16-vCPU cloud box)")
    parser.add_argument("--inventory-only", action="store_true", default=False,
                        help="Verify and checkpoint the staged GaiaSource and VariEclipsingBinary inventory, then stop")
    parser.add_argument("--checkpoint-dir", type=Path, default=DEFAULT_CHECKPOINT_DIR,
                        help="Local cache directory for per-GaiaSource-file atomic checkpoints")
    parser.add_argument("--checkpoint-gcs-prefix", type=str, required=True,
                        help=f"Create-only GCS prefix under gs://{BUCKET}/v1_release/ for durable checkpoints and report")
    parser.add_argument("--expected-gaia-files", type=int, default=PINNED_GAIA_SOURCE_FILE_COUNT,
                        help="Expected number of staged GaiaSource parquet files (default 2813)")
    parser.add_argument("--expected-veb-files", type=int, default=None,
                        help="Optional expected number of staged VariEclipsingBinary parquet files")
    parser.add_argument("--expected-veb-rows", type=int, default=PINNED_VEB_ROW_COUNT,
                        help="Expected total VariEclipsingBinary row count (default 2392500 from research/z2b_20261207_out.txt)")
    parser.add_argument("--target-epoch", type=float, default=DEFAULT_TARGET_EPOCH,
                        help="Coordinate propagation target Julian year (default 2000.0; no source found, chosen after DR4)")
    parser.add_argument("--sensitivity-epochs", type=float, nargs="*", default=(),
                        help="Additional sensitivity Julian-year epochs (2000.0 and 2019.0 are always evaluated)")
    parser.add_argument("--mag-window", type=float, nargs=2, metavar=("LO", "HI"), default=None,
                        help="Optional explicit exploratory G - ZTF_mag window (not preregistered)")
    parser.add_argument("--mag-band", choices=("rmag", "gmag"), default=S0_MAG_BAND,
                        help="ZTF band to use only when --mag-window is explicitly supplied")
    parser.add_argument("--out-json", type=Path, default=None, help="Optional local JSON report output path")
    return parser


def main(argv=None):
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    safe_out_json = None
    if args.out_json is not None:
        safe_out_json = Path(_check_safe_local_path(
            args.out_json, expected_suffixes={".json"}, must_exist=False, allow_dir=False, label="out_json",
        ))
        if safe_out_json.exists():
            raise FileExistsError(f"Refusing to overwrite existing out_json: {safe_out_json}")

    result = run_probe(
        limit_files=args.limit_files,
        sample_files=args.sample_files,
        workers=args.workers,
        veb_workers=args.veb_workers,
        inventory_workers=args.inventory_workers,
        inventory_only=args.inventory_only,
        checkpoint_dir=args.checkpoint_dir,
        checkpoint_gcs_prefix=args.checkpoint_gcs_prefix,
        expected_gaia_files=args.expected_gaia_files,
        expected_veb_files=args.expected_veb_files,
        expected_veb_rows=args.expected_veb_rows,
        target_epoch=args.target_epoch,
        sensitivity_epochs=args.sensitivity_epochs,
        mag_window=args.mag_window,
        mag_band=args.mag_band,
    )
    if safe_out_json is not None:
        write_json_create_only(safe_out_json, result, label="out_json")
    report_bytes = json.dumps(result, allow_nan=False, separators=(",", ":")).encode("utf-8")
    report_sha = hashlib.sha256(report_bytes).hexdigest()[:16]
    report_name = f"inventory_report_{report_sha}.json" if args.inventory_only else f"report_{report_sha}.json"
    report_gcs_uri = f"{result['checkpoint_gcs_prefix']}/reports/{report_name}"
    upload_stream(gcloud(), report_gcs_uri, lambda sink: sink.write(report_bytes))

    if args.inventory_only:
        inv = result["inventory_stats"]
        print(
            f"Inventory complete: gaia={result['gaia_files_selected']}/{result['gaia_files_total_available']} "
            f"({result['gaia_selection_mode']}), veb={result['veb_files_total']}, "
            f"reused={inv['total_files_reused']}, verified={inv['total_files_verified']}, "
            f"parts_reused={inv['total_parts_reused']}, parts_written={inv['total_parts_written']}, "
            f"parts_rejected={inv['total_parts_rejected']}"
        )
        print(f"Timing: {json.dumps(result['timing'], sort_keys=True)} | report_gcs_uri={report_gcs_uri}")
        return 0

    print(f"ZTF source: {result['ztf_source']} (md5={result['ztf_md5']}, total_rows={result['ztf_total_rows']:,}, "
          f"eb_rows={result['ztf_eb_rows']:,})")
    print(f"Scan status: {result['scan_completeness']} | target_epoch={result['evaluation']['policy']['target_epoch']} | "
          f"checkpoint_gcs_prefix={result['checkpoint_gcs_prefix']} | report_gcs_uri={report_gcs_uri}")
    print(f"Target epoch provenance: {result['target_epoch_provenance']['summary']}")
    print(f"ZTF purity disclosure (Chen et al. 2020 Table 4): EW 95.6%, EA 84.3%; reliable range r > 12.5 mag.")
    print(f"GaiaSource scanned: {result['gaia_files_selected']}/{result['gaia_files_total_available']} files "
          f"({result['gaia_selection_mode']}), {result['gaia_rows_scanned']:,} rows "
          f"(newly_scanned={result['checkpoints_newly_scanned']}, resumed={result['checkpoints_resumed']})")
    print(f"VariEclipsingBinary: {result['veb_stats']['veb_unique_ids']:,} unique IDs from "
          f"{result['veb_stats']['veb_files']:,} files ({result['veb_stats']['veb_rows']:,} rows)")
    print(f"Timing: {json.dumps(result['timing'], sort_keys=True)}")
    print(f"Match failures: {result['evaluation']['match_failures']}")
    print(f"Period diagnostics: {result['evaluation']['period_diagnostics']}")
    print(f"TDB_TO_TCB period-scale sensitivity: {json.dumps(result['evaluation']['tdb_to_tcb_period_scale_sensitivity'], sort_keys=True)}")
    print()
    print(format_stage_table(result["evaluation"]))
    for ep_key, diff in result["sensitivity_s1_diff"].items():
        print()
        print(f"Sensitivity epoch {ep_key}: {json.dumps(diff, sort_keys=True)}")
        if float(ep_key) != result["evaluation"]["policy"]["target_epoch"]:
            print(format_stage_table(result["sensitivity_evaluations"][ep_key]))
    return 0
