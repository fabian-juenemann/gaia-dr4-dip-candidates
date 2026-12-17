"""Build the offline human review practice set.

Run python -B -m cat1.practice_set --data DATA. The defaults are
training_set/private/items.parquet, inject/transits.parquet and
inject/private_key.json. cat1.inject writes one host at a time. For a full
practice build, use --transits and --injections to supply the combined
post-injection table (including REAL and NO_DIP) and a JSON array of unmodified
per-host records. A single record object is also accepted. All paths are under
DATA, including the exclusion files named in training_set/manifest.json.
Unscored tutorial panels are drawn first and written to practice/examples/.

Exit 1 means practice was built with a shortfall. Exit 2 means invalid input.
An existing practice directory is never overwritten.
"""

if __name__ == "__main__":
    from cat1.practice_set import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path, PureWindowsPath
from statistics import median
from string import ascii_uppercase, digits
import sys
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import features, inject, review_kit as kit, tier_evidence, training_set


SEED = 20261215
QUOTAS = (("REAL", None, 10), ("NO_DIP", None, 10), ("ARTEFACT", "colour", 4),
          ("ARTEFACT", "scan_angle", 3), ("ARTEFACT", "flagged", 3))
ITEMS = "training_set/private/items.parquet"
TRAINING_MANIFEST = "training_set/manifest.json"
TRANSITS = "inject/transits.parquet"
INJECTIONS = "inject/private_key.json"
OPTIONAL_TRANSITS = dict(bp_time=pa.float64(), rp_time=pa.float64(), n_af_present=pa.int64(),
                         source_id=pa.int64(), transit_id=pa.int64())


def local_path(data, name, suffixes):
    raw = data / name

    def check(path):
        if (path.drive.startswith("\\\\") or path.suffix.casefold() not in suffixes
                or any(part.casefold().startswith(".env") or part.casefold() == "dr4_vm_bundle"
                       for part in path.parts)):
            raise ValueError("Expected an allowed local input under --data")
        return path

    if PureWindowsPath(name).drive.startswith("\\\\"):
        raise ValueError("Expected an allowed local input under --data")
    check(raw)
    return check(training_set.data_path(data, name))


def input_digest(data, path):
    return dict(path=path.relative_to(data).as_posix(), sha256=kit.sha256_file(path))


def exclusions(data, manifest):
    records = manifest.get("exclusions") if isinstance(manifest, dict) else None
    if (not isinstance(records, list) or not all(isinstance(row, dict) for row in records)
            or len(records) != len(training_set.EXCLUSION_ROLES)
            or {row.get("role") for row in records} != set(training_set.EXCLUSION_ROLES)):
        raise ValueError("Training manifest must record all six exclusion files")
    excluded, seen, digests = set(), set(), []
    for record in records:
        if not isinstance(record.get("path"), str) or not record["path"]:
            raise ValueError("Training exclusion record lacks its input path")
        path = local_path(data, record["path"], (".csv", ".parquet", ".json"))
        digest = input_digest(data, path)
        if path in seen or digest["sha256"] != record.get("sha256"):
            raise ValueError(f"Training exclusion file repeated or changed for {record['role']}")
        ids = training_set.read_exclusion_ids(path)
        if not ids or len(ids) != record.get("rows") or len(set(ids)) != record.get("unique_ids"):
            raise ValueError(f"Training exclusion counts do not match for {record['role']}")
        excluded.update(ids)
        seen.add(path)
        digests.append(dict(digest, role=record["role"]))
    if len(excluded) != manifest.get("exclusion_count"):
        raise ValueError("Training exclusion union count does not match")
    return excluded, digests


def injection_records(payload):
    records = payload if isinstance(payload, list) else [payload]
    keyed = {}
    for row in records:
        item = row.get("item_id") if isinstance(row, dict) else None
        if not isinstance(item, str) or not item or item in keyed:
            raise ValueError("Expected unique nonempty item_id values in the injection records")
        keyed[item] = row
    return keyed


def applied_injection(item, record):
    if record is None:
        return False
    kind = item["artefact_type"]
    if record.get("requested_type") != kind or record.get("design", "classifier") != "classifier":
        raise ValueError("Practice artefacts must come from classifier injections of the assigned type")
    applied, indices, depth = (record.get(name) for name in ("artefact_type", "transit_indices", "d"))
    if applied is None and indices == []:
        return False
    if (applied != kind or not isinstance(indices, list) or len(indices) < 2
            or any(type(index) is not int for index in indices) or len(indices) != len(set(indices))
            or type(depth) not in (int, float) or not 0 < depth < 1):
        raise ValueError("Invalid successful classifier injection record")
    return True


def draw(items, records, excluded):
    """Reserve tutorial examples first, then draw and shuffle the scored items."""
    rng = np.random.default_rng(SEED)
    if excluded & training_set.unique_sources(items).keys():
        raise ValueError("Practice roster overlaps source IDs in the training exclusions")
    pools, hosts, item_ids = defaultdict(list), Counter(), set()
    strata = {(label, kind) for label, kind, _ in QUOTAS}
    for item in items:
        item_id, split = item["item_id"], item["split"]
        label, kind = key = item["label"], item["artefact_type"]
        if not isinstance(item_id, str) or not item_id or item_id in item_ids:
            raise ValueError("Expected unique nonempty item_id values in the training roster")
        item_ids.add(item_id)
        if (split not in training_set.SPLITS
                or (key not in strata and key != ("ARTEFACT", "single_fov"))):
            raise ValueError("Unknown training split, label or artefact type")
        if split != "train":
            continue
        if key not in strata:
            raise ValueError("Held-out artefact type in the training split")
        hosts[key] += 1
        if label == "ARTEFACT":
            if not applied_injection(item, records.get(item_id)):
                continue
        elif item_id in records:
            raise ValueError("A non-artefact practice item has an injection record")
        pools[key].append(item)

    examples = []
    for number, (label, kind, _) in enumerate(QUOTAS, 1):
        pool = pools[label, kind]
        pool.sort(key=lambda item: item["item_id"])
        # A zero-based position binds the example to the hashed inputs and
        # sorted eligible pool without exposing the roster or source ID.
        index = int(rng.integers(len(pool))) if pool else None
        example = pool.pop(index) if index is not None else None
        examples.append((dict(code=f"EX{number:02d}", label=label, artefact_type=kind, pool_index=index), example))

    scored, counts = [], []
    for (label, kind, quota), (_, example) in zip(QUOTAS, examples, strict=True):
        key = (label, kind)
        pool = pools[key]
        reserved = int(example is not None)
        size = min(len(pool), quota)
        scored.extend(pool[index] for index in rng.choice(len(pool), size=size, replace=False))
        counts.append(dict(label=label, artefact_type=kind, requested=quota, train_hosts=hosts[key],
                           eligible=len(pool) + reserved, tutorial_reserved=reserved,
                           drawn=size, missing=quota - size))

    alphabet = list(ascii_uppercase + digits)
    selected = {}
    for index in rng.permutation(len(scored)):
        while True:
            code = "".join(rng.choice(alphabet, size=8))
            # JavaScript sorts integer property names ahead of the others.
            if not code.isdigit() and code not in selected:
                selected[code] = scored[index]
                break
    return selected, counts, examples


def transit_rows(path, ids):
    grouped = defaultdict(list)
    with pq.ParquetFile(path) as file:
        schema = file.schema_arrow
        if len(set(schema.names)) != len(schema.names):
            raise ValueError("Duplicate columns in per-transit table")
        fields = {field.name: field.type for field in inject.TRANSIT_SCHEMA}
        fields.update({key: dtype for key, dtype in OPTIONAL_TRANSITS.items()
                       if key in schema.names})
        if any(key not in schema.names or schema.field(key).type != dtype
               for key, dtype in fields.items()):
            raise ValueError("Expected the common per-transit schema with exact integer IDs")
        values = pa.array(ids, type=pa.string())
        for batch in file.iter_batches(columns=list(fields)):
            rows = batch.filter(pc.is_in(batch["item_id"], value_set=values))
            for row in rows.to_pylist():
                grouped[row["item_id"]].append(row)
    return grouped


def panel_and_answer(item, rows, record):
    indices = [row["transit_index"] for row in rows]
    if None in indices or len(set(indices)) != len(indices):
        raise ValueError("Transit indices must be unique and nonnull per practice item")
    for name in ("source_id", "transit_id"):
        for row in rows:
            if name in row:
                try:
                    training_set.source_id(row[name])
                except ValueError as exc:
                    raise ValueError(f"Transit table has an invalid {name}") from exc
    if any(row.get("source_id", item["source_id"]) != item["source_id"] for row in rows):
        raise ValueError("Practice transits do not match the roster source")
    if any(row["marked"] is None or row["valid_g"] is None for row in rows):
        raise ValueError("Marked and valid_g must not be null for practice transits")
    rows = sorted(rows, key=lambda row: (row["time_tcb"] if kit.finite(row["time_tcb"]) else math.inf,
                                        row["transit_index"]))
    marked = [row for row in rows if row["marked"]]
    if not marked or not all(features._valid(row) for row in marked):
        raise ValueError("Each selected practice item needs valid marked transits")
    unmarked = [row for row in rows if not row["marked"] and features._valid(row)]
    groups = tier_evidence.scan_indices(row["time_tcb"] for row in marked)
    scans = groups[-1]
    scan_index = {row["transit_index"]: idx for row, idx in zip(marked, groups, strict=True)}
    label, kind = item["label"], item["artefact_type"]
    if (label != "NO_DIP" and scans < 2):
        raise ValueError("A real eclipse or injection in practice needs separate marked scans")
    if kind is not None and {row["transit_index"] for row in marked} != set(record["transit_indices"]):
        raise ValueError("Marked transits disagree with the private injection record")

    # The common table carries no per-window mask. Use the classifier's
    # valid unmarked baseline, not a reconstruction of the kit's event table.
    g_base, g_scatter = features._baseline(unmarked, "g_flux")
    depths = {}
    for band in kit.BANDS:
        name = f"{band}_flux"
        base, _ = features._baseline(unmarked, name)
        estimates = [features._depth(row[name], base) for row in marked
                     if features._positive(row[name]) and kit.finite(base)]
        depths[band] = 100 * median(estimates) if estimates else None
    panel_rows = []
    for row in rows:
        baseline = not row["marked"] and features._valid(row)
        depth = features._depth(row["g_flux"], g_base) if (baseline or row["marked"]) else None
        error = max(row["g_flux_error"] / g_base, g_scatter) if kit.finite(depth) else None
        ccds = row.get("n_af_present")
        if ccds is not None and not 0 <= ccds <= 9:
            raise ValueError("Invalid AF CCD count in the per-transit table")
        curve = dict(marked=row["marked"], baseline=baseline, scan_pos_angle=row["scan_angle_deg"],
                     g_depth=depth, g_depth_error=error, n_af_present=ccds,
                     scan_index=scan_index.get(row["transit_index"]))
        for band in kit.BANDS:
            # Use explicit band times if supplied, even when a value is null.
            curve[f"{band}_time"] = row.get(f"{band}_time", row["time_tcb"])
            for field in ("flux", "flux_error"):
                curve[f"{band}_{field}"] = row[f"{band}_{field}"]
        panel_rows.append(curve)
    summary = dict(n_transits=len(rows), n_marked=len(marked), n_distinct_scans=scans)
    photometry = dict(phot_g_mean_mag=item["g_mag"], bp_rp=item["bp_rp"])
    answer = dict(truth=label, artefact_type=kind,
                  explanation=explain(label, kind, marked, scans, depths, g_base, record))
    return (panel_rows, [row for row in panel_rows if row["marked"]], summary, photometry), answer


def explain(label, kind, marked, scans, depths, g_base, record):
    def value(number, unit=" percent"):
        number = 0.0 if number == 0 else number
        return f"{number:.3g}{unit}" if kit.finite(number) else "unavailable"

    band_depths = "; ".join(f"{band.upper()} {value(depth)}" for band, depth in depths.items())
    measured = f"Median measured drops relative to the unmarked baseline ({band_depths})."
    if label == "REAL":
        return f"Observed primary-eclipse transits were marked in {scans} separate scans. {measured}"
    if label == "NO_DIP":
        if not kit.finite(g_base):
            return "This is a no-dip practice window. There is not enough usable baseline to measure a change."
        change = -depths["g"]
        errors = median(features._significance(row, g_base) for row in marked)
        comparison = ("The median drop does not exceed one published G flux error."
                      if errors <= 1 else "The median drop exceeds one published G flux error. "
                      "Check the surrounding scatter and whether the bands support a coherent dip.")
        return (f"This is a no-dip practice window. The median relative change in G was {value(change)} "
                f"({value(errors, '')} published G flux errors in the drop direction). {comparison}")

    depth = value(record["d"] * 100)
    if kind == "scan_angle":
        angles = sorted(row["scan_angle_deg"] % kit.ANGLE_PERIOD_DEG for row in marked
                        if kit.finite(row["scan_angle_deg"]))
        if len(angles) != len(marked):
            raise ValueError("A scan-angle injection mark lacks its angle")
        turn = kit.ANGLE_PERIOD_DEG
        span = turn - max(b - a for a, b in zip(angles, angles[1:] + [angles[0] + turn], strict=True))
        return (f"The injection reduced G, BP and RP fluxes by {depth} in {scans} scans. "
                f"The marked angles span {value(span, ' degrees')} after folding. {measured}")
    intro = (f"The injection reduced G flux by {depth} in {scans} scans "
             "and left BP and RP fluxes unchanged.")
    if kind == "flagged":
        flagged = sum(any(row[name] not in (None, 0) for name in inject.PROC_FLAGS) for row in marked)
        if flagged != len(marked):
            raise ValueError("A flagged injection mark lacks a nonzero processing flag")
        intro += (f" {flagged} of {len(marked)} marked crossings had a processing flag. "
                  "The panel does not show those flags, and a flag alone does not establish an artefact.")
    return f"{intro} {measured}"


def practice_page(answers, namespace):
    def options(values):
        return '<option value="">Choose</option>' + "".join(
            f'<option value="{value}">{value}</option>' for value in values)

    inline_answers = json.dumps(answers, ensure_ascii=True).replace("<", r"\u003c")
    body = f"""<h1>Panel review practice</h1>
<section>
<p>Work alone and use only the panel. Submit one answer to see the training truth and explanation.
The practice result is a record of your answers, not a pass mark.</p>
<p>Practice plots use the crossing time where a separate BP or RP time column was not supplied.
The depth plot uses valid unmarked crossings as the baseline. Unavailable AF CCD counts are not inferred.</p>
</section>
<p id="status" role="status"></p>
<img id="image" alt="Panel with light curves, event close-ups and scan angles" hidden>
<form id="answer" hidden>
<label>Category <select id="category" required>{options(kit.CATEGORIES)}</select></label>
<label>Reason for artefact <select id="reason">{options(kit.REASONS)}</select></label>
<label>Specify other reason <input id="other_reason"></label>
<label>Confidence <select id="confidence" required>{options(kit.CONFIDENCES)}</select></label>
<button type="submit">Submit and reveal</button>
</form>
<section id="feedback" aria-live="polite" hidden>
<h2 id="truth"></h2>
<p id="explanation"></p>
<button id="next" type="button">Next panel</button>
</section>
<section id="results" hidden>
<h2>Practice record</h2>
<ul id="counts"></ul>
<button id="export" type="button">Download answers CSV</button>
<p>The CSV records the fixed category and reason choices, the training truth and the UTC time
of each answer. Confidence and the explanation for “other” are form fields only.</p>
</section>
<noscript>Enable JavaScript to use this offline practice page.</noscript>
<script>
"use strict";
const answers = {inline_answers};
const storage = "panel-practice-{namespace}";
const categories = {json.dumps(kit.CATEGORIES)};
const labels = {json.dumps(training_set.LABELS)};
const artefactTypes = {json.dumps([kind for _, kind, _ in QUOTAS if kind is not None])};
""" + FORM_SCRIPT + """
</script>"""
    # Keep the kit's styling and its local-only content security policy.
    return kit.page("Panel review practice", body)


FORM_SCRIPT = r"""
const el = id => document.getElementById(id);
const codes = Object.keys(answers);
let index = 0;
let records = [];
let storageOk = true;
try {
    const saved = JSON.parse(localStorage.getItem(storage));
    if (saved && Array.isArray(saved.records) && saved.records.length <= codes.length &&
        saved.records.every((row, i) => row.code === codes[i]) &&
        Number.isInteger(saved.index) && saved.index >= 0 && saved.index <= saved.records.length) {
        records = saved.records;
        index = saved.index;
    }
} catch (_) {
    storageOk = false;
}
function persist() {
    try { localStorage.setItem(storage, JSON.stringify({index, records})); }
    catch (_) { storageOk = false; }
}
function adjust() {
    const artefact = el("category").value === "artefact";
    el("reason").disabled = !artefact;
    el("reason").required = artefact;
    if (!artefact) el("reason").value = "";
    const other = artefact && el("reason").value === "other";
    el("other_reason").disabled = !other;
    el("other_reason").required = other;
    if (!other) el("other_reason").value = "";
}
function count(label, choices, values) {
    const line = document.createElement("li");
    line.textContent = label + " " +
        choices.map(key => key + " " + values.filter(value => value === key).length).join(", ");
    el("counts").append(line);
}
function show() {
    const code = codes[index];
    const row = records[index];
    const item = answers[code];
    el("status").textContent = records.length + " of " + codes.length + " answered." +
        (code ? " Panel " + (index + 1) + " (" + code + ".png)." : "") +
        (storageOk ? "" : " Browser storage unavailable. Keep this page open until you export.");
    el("image").hidden = !code;
    el("answer").hidden = !code || !!row;
    el("feedback").hidden = !code || !row;
    el("results").hidden = !!code;
    if (code) {
        el("image").src = "panels/" + code + ".png";
        if (row) {
            el("truth").textContent = item.truth + (item.artefact_type ? " (" + item.artefact_type + ")" : "");
            el("explanation").textContent = item.explanation;
            el("next").textContent = index + 1 === codes.length ? "Show counts" : "Next panel";
        } else {
            el("truth").textContent = "";
            el("explanation").textContent = "";
            el("answer").reset();
            adjust();
        }
    } else {
        el("counts").replaceChildren();
        count("Your answers", categories, records.map(row => row.answer));
        count("Training truth", labels, codes.map(key => answers[key].truth));
        count("Injected types", artefactTypes, codes.map(key => answers[key].artefact_type));
        el("export").disabled = !records.length;
    }
}
el("category").addEventListener("change", adjust);
el("reason").addEventListener("change", adjust);
el("other_reason").addEventListener("input", () => el("other_reason").setCustomValidity(""));
el("answer").addEventListener("submit", event => {
    event.preventDefault();
    if (!codes[index] || records[index]) return;
    adjust();
    const other = el("other_reason");
    other.setCustomValidity(other.required && !other.value.trim() ? "Describe the reason." : "");
    if (!el("answer").reportValidity()) return;
    records.push({
        code: codes[index], answer: el("category").value, reason: el("reason").value,
        other_reason: other.value.trim(), confidence: el("confidence").value,
        time: new Date().toISOString()
    });
    persist();
    show();
    el("next").focus();
});
el("next").onclick = () => {
    if (!records[index]) return;
    index++;
    persist();
    show();
    (codes[index] ? el("category") : el("export")).focus();
};
el("export").onclick = () => {
    if (!records.length || records.length !== codes.length) return;
    const quote = value => '"' + value.replaceAll('"', '""') + '"';
    const lines = ["code,answer,reason,truth,time"];
    for (const row of records) {
        lines.push([row.code, row.answer, row.reason, answers[row.code].truth, row.time].map(quote).join(","));
    }
    const url = URL.createObjectURL(new Blob([lines.join("\r\n") + "\r\n"], {type: "text/csv;charset=utf-8"}));
    const link = document.createElement("a");
    link.href = url;
    link.download = "practice-answers.csv";
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
};
persist();
show();
"""


def build(data, items=ITEMS, transits=TRANSITS, injections=INJECTIONS):
    data = Path(data).resolve()
    output = training_set.data_path(data, "practice")
    if output.exists() or (data / "practice").is_symlink():
        raise ValueError("The practice output already exists")
    paths = dict(items=local_path(data, items, (".parquet",)),
                 transits=local_path(data, transits, (".parquet",)),
                 injections=local_path(data, injections, (".json",)),
                 training_manifest=local_path(data, TRAINING_MANIFEST, (".json",)))
    inputs = {name: input_digest(data, path) for name, path in paths.items()}
    excluded, inputs["exclusions"] = exclusions(
        data, json.loads(paths["training_manifest"].read_text(encoding="utf-8")))
    roster = training_set.read_parquet(paths["items"], [(f.name, f.type) for f in training_set.ITEM_SCHEMA])
    records = injection_records(json.loads(paths["injections"].read_text(encoding="utf-8")))
    selected, counts, examples = draw(roster, records, excluded)
    grouped = transit_rows(paths["transits"], [item["item_id"] for item in selected.values()]
                            + [item["item_id"] for _, item in examples if item is not None])
    answers, panels = {}, {}
    for code, item in selected.items():
        item_id = item["item_id"]
        panels[code], answers[code] = panel_and_answer(item, grouped[item_id], records.get(item_id))
    totals = Counter(answer["truth"] for answer in answers.values())
    manifest = dict(seed=SEED, numpy_version=np.__version__, split="train", inputs=inputs,
                    excluded_source_count=len(excluded), order=list(panels),
                    examples=[record for record, _ in examples],
                    counts=dict(total=len(panels), by_label={label: totals[label] for label in training_set.LABELS},
                                strata=counts),
                    shortfalls=[row for row in counts if row["missing"]])
    # atomic-publication: output
    with TemporaryDirectory(prefix=".practice-", dir=output.parent) as temporary:
        folder = Path(temporary) / "practice"
        images = folder / "panels"
        images.mkdir(parents=True)
        example_images = folder / "examples"
        example_images.mkdir()
        for example, item in examples:
            if item is None:
                continue
            item_id = item["item_id"]
            panel, _ = panel_and_answer(item, grouped[item_id], records.get(item_id))
            code = example["code"]
            path = example_images / f"{code}.png"
            kit.draw_panel(path, code, *panel)
            example["sha256"] = kit.sha256_file(path)
        hashes = []
        for code, panel in panels.items():
            path = images / f"{code}.png"
            kit.draw_panel(path, code, *panel)
            hashes.append(kit.sha256_file(path))
        kit.write_json(folder / "manifest.json", manifest)
        kit.write_json(folder / "answers.json", answers)
        namespace = kit.sha256_file(folder / "answers.json") + "".join(hashes)
        page = practice_page(answers, sha256(namespace.encode("ascii")).hexdigest())
        (folder / "index.html").write_text(page, encoding="utf-8", newline="\n")
        folder.rename(output)
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--items", default=ITEMS)
    parser.add_argument("--transits", default=TRANSITS)
    parser.add_argument("--injections", default=INJECTIONS)
    args = parser.parse_args(argv)
    try:
        manifest = build(args.data, args.items, args.transits, args.injections)
    except (ValueError, OSError, pa.ArrowException) as exc:
        parser.exit(2, f"{exc}\n")
    for gap in manifest["shortfalls"]:
        label = " ".join(filter(None, (gap["label"], gap["artefact_type"])))
        print(f"Practice shortfall for {label}: {gap['missing']} of {gap['requested']} missing.", file=sys.stderr)
    return int(bool(manifest["shortfalls"]))
