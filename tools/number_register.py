"""Number register and one-page status of a finished run, the two inputs of goal_check NUM that no other step writes.

A whole number from a JSON or Parquet file of the run folder is registered with its own source, so the goal check reads that
file again. Every other number (repository tables, constants, filtered lists, interval bounds kept as text) is resolved here a
second time with the code of fill_release_numbers.py and stored in numbers_values.json with the SHA-256 of its source.

usage: python -m tools.number_register RUN_DIR
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.number_register import main

    raise SystemExit(main())

from hashlib import sha256
import json
from pathlib import Path
import sys

from tools import fill_release_numbers as fill
from tools.render_numbers import MARKER, parse_number

PACKAGE = fill.REPO / "release" / "package"
STATUS = """# Status of release v1.0.0, stage 1

<!-- numbers:begin@en -->
The catalogue run closed {{RUNLIST_PROCESSED}}<!-- num:runlist_processed --> of {{RUNLIST_SOURCES}}<!-- num:runlist_sources --> run-list sources.
The final classes hold {{TIER_A_COMPLETE}}<!-- num:tier_a_complete --> sources in Tier A complete, {{TIER_A_PARTIAL}}<!-- num:tier_a_partial --> in Tier A partial and {{TIER_B}}<!-- num:tier_b --> in Tier B.
<!-- numbers:end -->

## Open items

- Stage 2 adds the code, the test region, the extended search check, the KA control run, the auxiliary classifier and the detector ensemble.
- The complete comparison with the Gaia DR4 variability tables and the blinded review kit follow with a later version.
- Gaia Test 1B is pending and has no vote.
- Only one brightness range was calibrated and only Test 4 passed there. The pooled failures of K1 (scan angle, Test 1B pending), K5 (inactive Test 5) and K6 (Test 6, only reported) stay on record.

## Owner actions

- Accept the package.
- Give the separate go for the upload.
- Complete the record fields for creators, license, access right, related identifiers and description.
- Switch off the automatic archive integration of the code host and revoke the two old credentials.
"""


def build(run):
    mapped, _ = fill.load_map(PACKAGE / "numbers_map.toml")
    readme = (PACKAGE / "README.md").read_text(encoding="utf-8")
    values, registry = {}, {}
    for key in sorted({m["key"] for m in MARKER.finditer(readme + STATUS)}):
        name = key.upper()
        entry = mapped[name]
        printed = fill.resolve(name, entry, run)
        info = dict(stage=entry["stage"], denominator=entry["denominator"])
        own, where = entry.get("root") == "run" and entry.get("format", "int") == "int", entry.get("where")
        if own and entry["kind"] == "json":
            registry[key] = dict(info, source=entry["source"], recompute=dict(op="json_field", field=entry["path"]))
        elif own and entry["kind"] == "parquet_rows":
            step = dict(op="parquet_count", **{k: where[k] for k in ("column", "equals")}) if where else dict(op="parquet_rows")
            registry[key] = dict(info, source=entry["source"], recompute=step)
        else:
            value = parse_number(printed, "en")
            values[key] = dict(value=int(value) if value == int(value) else float(value), source=entry["source"],
                               root=entry.get("root", "repo"), sha256=sha256(fill.source_path(entry, run).read_bytes()).hexdigest())
            registry[key] = dict(info, source="numbers_values.json", recompute=dict(op="json_field", field=f"{key}.value"))
    status = fill.PLACEHOLDER.sub(lambda hit: fill.resolve(hit[1], mapped[hit[1]], run), STATUS)
    return {"numbers_values.json": json.dumps(values, indent=1, sort_keys=True) + "\n",
            "numbers_registry.json": json.dumps(registry, indent=1, sort_keys=True) + "\n", "STATUS.md": status}


def main(argv=None):
    run = Path((sys.argv[1:] if argv is None else argv)[0])
    for name, text in build(run).items():
        with (run / name).open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        print("NUMBER_REGISTER", name, sha256(text.encode("utf-8")).hexdigest())
