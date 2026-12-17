"""Class guard (r100pipe1): cloud/rebuild.sh runs no shell pipelines.

rebuild.sh runs under ``set -Eeuo pipefail``. In a pipeline whose reader exits before it has read
everything (head, grep -q, read, awk exit, or a checker that never reads stdin), the writer dies of
SIGPIPE and pipefail turns that into exit 141, which fails the step although nothing failed. The
R100e probe (b37d984, gs://.../probe_runs/r100-rehearsal5-b37d984/) stopped at step legacy that way
under full CPU load. Feeding a command from a here-string has no writer process, so it cannot raise
SIGPIPE, while a real checker failure still returns non-zero (rule 16).
"""

from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
REBUILD = REPO / "cloud" / "rebuild.sh"


def _pipeline_lines(text: str) -> list[tuple[int, str]]:
    hits = []
    for number, line in enumerate(text.splitlines(), 1):
        code = line.strip()
        if code[:1] == "#":
            continue
        code = re.sub(r"'[^']*'", "''", code)
        code = re.sub(r'"(?:\\.|[^"\\])*"', '""', code)
        code = re.sub(r"\[\[.*?\]\]", "", code)  # regex and extglob alternatives inside [[ ]]
        code = code.replace("||", "")
        code = re.sub(r"^[\w@*.=|()-]+\)", "", code)  # case pattern label a|b)
        code = re.sub(r"^[\w|-]+\|\\$", "", code)  # continued case pattern line a|b|\
        code = re.sub(r"@\([^)]*\)", "", code)
        if "|" in code:
            hits.append((number, line.strip()))
    return hits


def test_rebuild_sh_has_no_pipeline_that_can_raise_sigpipe():
    text = REBUILD.read_text(encoding="utf-8")
    assert "set -Eeuo pipefail" in text
    assert _pipeline_lines(text) == [], "use a here-string or a file instead of a pipeline under pipefail"

    # The checksum checks still fail closed: a wrong or missing pinned sum stops the step.
    checks = [line.strip().rstrip("&").strip() for line in text.splitlines()
              if line.strip().startswith("sha256sum --check <<< ")]
    assert len(checks) == 3
    sha = shutil.which("sha256sum")
    assert sha is not None
    for check in checks:
        target = re.search(r'\$\w+  (.+)"$', check).group(1)

        def run(pinned: str) -> int:
            script = f'set -Eeuo pipefail\nRUN_SCRATCH_ROOT={tmp}\nstaged_campaign={tmp}/all57k_targets.parquet\n'
            script += f'sum={pinned}\nC1_CAMPAIGN_SHA256={pinned}\n{check}\n'
            return subprocess.run(["bash", "-c", script], capture_output=True).returncode

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(target.replace("$RUN_SCRATCH_ROOT", tmp).replace("$staged_campaign", f"{tmp}/all57k_targets.parquet"))
            path.write_bytes(b"payload")
            good = subprocess.run([sha, str(path)], capture_output=True, text=True).stdout.split()[0]
            assert run(good) == 0, check
            assert run("0" * 64) != 0, check
            assert run("''") != 0, check
