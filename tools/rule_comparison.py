"""Aggregate comparison of the three tier rules on identical measurements (README Table 9, docs/PREREGISTRATION.md).

Reads the sealed projection of the catalogue run and the closed control counts. Writes counts only, no source rows.

usage: python -m tools.rule_comparison PROJECTION_TAR COUNTS_JSON RUN_DIR OUT_JSON
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.rule_comparison import main

    raise SystemExit(main())

from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
import tarfile

import pyarrow.parquet as pq

from cat1 import config as cfg, scoring_checkpoint as save, scoring_pair as pair, tables, tiers

# Keys as in cat1/scoring_individual.py, names as in the README.
RULES = {"historical": "historical", "colour64": "colour_reported_only", "individual": "individual"}
SHOWN = ("TIER_A_COMPLETE", "TIER_A_PARTIAL", "TIER_B")
# Every reason text the classifier and the episode evidence can record (cat1/tiers.py classify_pre_amendment,
# _pre_amendment_result, _evaluate_post_amendment_gates and classify, cat1/tier_evidence.py decide), without its
# measured value. An unknown text stops the comparison.
TEXTS = tuple((re.compile(pattern), label) for pattern, label in (
    (r"event is a brightening|event sign is brightening", "event_is_a_brightening"),
    (r"the detector describes a dynamical signal without a photometric event|event sign is non_variable_dynamical",
     "no_photometric_event"),
    (r"event sign not measured", "event_sign_not_measured"),
    (r"(claim )?sign disagreement.*", "sign_disagreement"),
    (r"no marked transit times|one marked rotation group|n_distinct_scans=\d+ < 2", "fewer_than_two_marked_scans"),
    (r"one episode: .*|recurrence unavailable", "no_repeated_episodes"),
    (r"no positive G depth", "no_positive_g_depth"),
    (r"no positive clean G depth|clean_g_event_depth is not finite positive", "no_positive_clean_g_depth"),
    (r"fewer than 2 non-failed original marked scans \(\d+\)|n_clean_scans=\d+ < 2", "fewer_than_two_clean_scans"),
    (r"single episode: .*|clean_recurrence=.* insufficient|n_clean_episodes=\d+ < 2", "no_repeated_clean_episodes"),
    (r"episode significance below 5 sigma", "episode_below_five_sigma"),
    (r"n_baseline=\d+ < MIN_SIGMA_BASELINE=\d+|baseline stats unavailable", "baseline_not_usable"),
    (r"mark_basis is NONE", "no_mark_basis"),
    (r"episode evidence .*", "no_episode_evidence"),
    (r"deciding source-level failure", "deciding_test_failed"),
    (re.escape(tiers.D12_INTERIM_REASON), "blocked_by_d12_interim"),
))
TEST_TEXT = re.compile("(" + "|".join(tiers.TEST_NAMES) + ") (failed|not testable|not calibrated)")


def need(ok, message):
    if not ok:
        raise SystemExit(f"rule comparison stopped: {message}")


def cells(classes, total, missing=0):
    need(set(classes) <= set(cfg.CLASSES) and sum(classes.values()) + missing == total, "class counts do not add up")
    shown = {name: classes.get(name, 0) for name in SHOWN}
    return dict(total=total, **shown, other_or_no_class=total - sum(shown.values()),
                classes={name: classes.get(name, 0) for name in cfg.CLASSES}, without_class=missing)


def label(text):
    test = TEST_TEXT.fullmatch(text)
    if test:
        return f"test_{tiers.TEST_NAMES.index(test[1]) + 1}_{test[2].replace(' ', '_')}"
    if re.fullmatch(r"veto:[a-z0-9_]+", text):
        return text
    found = [name for pattern, name in TEXTS if pattern.fullmatch(text)]
    need(len(found) == 1, f"unknown reason {text!r}")
    return found[0]


def recorded(arm, evidence):
    """Labels of the reason texts of both classification stages and of the episode evidence."""
    texts = [text for cls, joined in ((arm["c_pre"], arm["pre_reason"]), (arm["c_new"], arm["post_reason"]))
             if cls not in cfg.TIER_A_CLASSES for text in joined.split("; ")]
    if evidence["evidence_status"] not in (None, cfg.PASSED):
        texts += evidence["evidence_reasons"]
    return set(map(label, texts))


def reasons(rule, scans, recurrence, effective, vetoes, flags, texts):
    """Every recorded reason that withholds Tier A from one source under one rule."""
    found = {"fewer_than_two_marked_scans"} if scans < 2 else set()
    if recurrence != cfg.TIER_A_RECURRENCE:
        found.add("no_repeated_episodes")
    for number in cfg.TIER_A_TESTS:
        # A missing result on Test 1, 2 or 6 alone leaves Tier A partial open. Tests 3 and 4 must pass.
        if (number != 6 or rule == "historical") and (
                effective[number] == cfg.FAILED or number in (3, 4) and effective[number] != cfg.PASSED):
            found.add(f"test_{number}_{effective[number].lower()}")
    return found | set(vetoes) | texts | {name for name, on in flags.items() if on}


def read(tar):
    """Yield (source_id, {rule: (class, reasons)}) and check the sealed file against its own selection record."""
    with tarfile.open(tar, "r:") as archive:
        need(sorted(archive.getnames()) == ["complete", "per_source.jsonl", "projection", "selected"], "archive content")
        selected = save._unpack(json.loads(archive.extractfile("selected").read()))
        need(archive.extractfile("complete").read().decode("ascii") == selected["projection"], "completion record")
        digest = sha256()
        stream = archive.extractfile("projection")
        head = next(stream)
        digest.update(head)
        comparison = save._unpack(json.loads(head))[2]
        need(comparison == selected["comparison"], "different comparison")
        yield comparison
        for raw in stream:
            digest.update(raw)
            old, row, *_ = save._unpack(json.loads(raw))
            need(old["source_id"] == row["source_id"] and old["input_sha256"] == row["input_sha256"], "different inputs")
            scans, recurrence, out = row["n_distinct_scans"], row["recurrence"], {}
            for rule in pair.POLICIES:
                arm = old[rule]
                out[rule] = arm["candidate_class"], reasons(
                    rule, scans, recurrence, dict(zip(pair.TESTS, arm["effective"], strict=True)), arm["vetoes"],
                    {k: arm[k] for k in ("blocked_by_d12_interim", "sign_disagreement", "ceiling_clamped")},
                    recorded(arm, arm))
            dec = row["decision"]
            out["individual"] = dec["candidate_class"], reasons(
                "individual", scans, recurrence, {i: v["effective"] for i, v in row["calibration"].items()}, row["vetoes"],
                dict(blocked_by_d12_interim=dec["blocked_by_d12_interim"], ceiling_clamped=dec["ceiling_clamped"],
                     sign_disagreement=dec["sign_resolution"]["tier_a_sign_disagreement"]),
                recorded(dict(dec, pre_reason=dec["c_pre_reason"], post_reason=dec["c_new_reason"]), row))
            yield row["source_id"], out
        need(digest.hexdigest() == selected["projection"], "changed projection")


def build(tar, counts, run):
    stream = read(tar)
    need(next(stream) == counts["comparisons_sha256"], "control counts belong to another comparison")
    table = pq.read_table(run / "tables" / tables.CLASSES_PARQUET, columns=["source_id", "candidate_class"])
    final = dict(zip(table["source_id"].to_pylist(), table["candidate_class"].to_pylist(), strict=True))
    classes, moves = {rule: Counter() for rule in RULES}, Counter()
    withheld, shared, seen = {rule: Counter() for rule in RULES}, Counter(), set()
    for sid, arms in stream:
        need(sid not in seen and final.get(sid) == arms["individual"][0], "class differs from the published class")
        seen.add(sid)
        for rule, (cls, why) in arms.items():
            classes[rule][cls] += 1
            if cls not in cfg.TIER_A_CLASSES:
                need(why, "Tier A withheld without a recorded reason")
                withheld[rule][tuple(sorted(why))] += 1
        if all(cls not in cfg.TIER_A_CLASSES for cls, _ in arms.values()):
            shared[tuple(sorted(set.intersection(*(why for _, why in arms.values()))))] += 1
        moves[tuple(arms[rule][0] for rule in RULES)] += 1
    need(len(seen) == len(final) == len(table), "coverage")
    known = counts["counts"]["populations"]["all"]["classes"]
    need({k: v for k, v in known.items() if v} == dict(classes["individual"]), "closed class counts differ")
    size, report = len(seen), {}
    report["runlist"] = {RULES[rule]: cells(classes[rule], size) for rule in RULES}
    for kind in ("positive", "negative"):
        block = counts["controls"]["measured"][kind]
        report[kind] = {RULES[rule]: cells(block["by_policy"][rule]["classes"], block["n"], block["by_policy"][rule]["missing"])
                        for rule in RULES}
    design = counts["controls"]["design"]["reference"]
    need(design["individual"] == "same" and set(design) == set(RULES), "control times")
    groups = lambda box: [dict(reasons=list(k), count=n) for k, n in sorted(box.items(), key=lambda x: (-x[1], x[0]))]
    return dict(
        note="Counts only. The individual rule sets the class. The times of the negative controls come from the individual "
             "rule. A rule whose own distribution is different or empty has no rate from them.",
        comparison_sha256=counts["comparisons_sha256"], rules=list(RULES.values()), **report,
        negative_control_times={RULES[rule]: state for rule, state in design.items()},
        negative_control_windows=counts["controls"]["negative_cells"],
        changed_historical_to_individual=sum(n for k, n in moves.items() if k[0] != k[2]),
        changed_colour_reported_only_to_individual=sum(n for k, n in moves.items() if k[1] != k[2]),
        transitions=[dict(zip((*RULES.values(), "count"), (*k, n), strict=True)) for k, n in sorted(moves.items())],
        tier_a_withheld={RULES[rule]: groups(withheld[rule]) for rule in RULES},
        tier_a_withheld_shared_by_all_rules=groups(shared))


def main(argv=None):
    tar, counts, run, out = map(Path, sys.argv[1:] if argv is None else argv)
    report = build(tar, json.loads(counts.read_text(encoding="utf-8")), run)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("x", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(report, indent=1) + "\n")
    print("RULE_COMPARISON", report["runlist"]["individual"]["total"], sha256(out.read_bytes()).hexdigest())
