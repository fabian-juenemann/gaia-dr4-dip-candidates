"""tools/rule_comparison.py on a small synthetic projection in the sealed file format."""
from collections import Counter
from hashlib import sha256
import io
import json
import tarfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import config as cfg, scoring_checkpoint as save, tiers
from tools import rule_comparison as rc

PASS = dict.fromkeys(range(1, 7), "PASSED")


def source(sid, classes, texts, *, scans=2, recurrence="REPEATED", effective=None, new=None, vetoes=(), evidence=()):
    """One source with the recorded stage texts per rule. A Tier A stage carries its own sentence, which is no reason."""
    effective = {**PASS, **(effective or {})}
    proof = dict(vetoes=vetoes, evidence_reasons=vetoes or evidence or ("affirmed F1-F3 evidence passed",),
                 evidence_status="NOT_TESTABLE" if vetoes else "FAILED" if evidence else "PASSED")
    stages = [dict(candidate_class=cls, c_pre=cls, c_new=cls, blocked_by_d12_interim=False, ceiling_clamped=False)
              for cls in classes]
    texts = [text or "tests 3 and 4 passed, no deciding test failed, test 1 not testable" for text in texts]
    old = [dict(stage, **proof, pre_reason=text, post_reason=text, sign_disagreement=False,
                effective=tuple(effective[i] for i in range(1, 7))) for stage, text in zip(stages, texts)]
    decision = dict(stages[2], c_pre_reason=texts[2], c_new_reason=texts[2],
                    sign_resolution=dict(tier_a_sign_disagreement=False))
    row = dict(proof, source_id=sid, input_sha256="a" * 64, n_distinct_scans=scans, recurrence=recurrence, decision=decision,
               calibration={i: dict(effective=v) for i, v in (effective | (new or {})).items()})
    return dict(source_id=sid, input_sha256="a" * 64, historical=old[0], colour64=old[1]), row, {}, {}, {}, {}


CLASSES = {
    11: ("TIER_B", "TIER_A_COMPLETE", "TIER_A_COMPLETE"), 12: ("TIER_B", "TIER_B", "TIER_A_PARTIAL"), 13: ("TIER_B",) * 3,
    14: ("SINGLE_EVENT_UNCONFIRMED",) * 3, 15: ("TIER_B",) * 3, 16: ("TIER_B",) * 3, 17: ("NOT_A_DIP",) * 3,
}
WEAK = "episode significance below 5 sigma"
WINDOWS = dict(placed_scan_recurrence_counts={"2": {"ONE_EPISODE": 3}})
CLEAN = ("n_clean_scans=1 < 2", "clean_recurrence='ONE_EPISODE' insufficient")
SOURCES = [
    source(11, CLASSES[11], ("bp_rp failed", None, None), effective={6: "FAILED"}),
    source(12, CLASSES[12], ("time_cluster not calibrated", "time_cluster not calibrated", None),
           effective={1: "NOT_TESTABLE", 4: "NOT_CALIBRATED"}, new={4: "PASSED"}),
    source(13, CLASSES[13], ("moving_object failed; bp_rp failed", "moving_object failed", "moving_object failed"),
           effective={3: "FAILED", 6: "FAILED"}, vetoes=("veto:x",)),
    source(14, CLASSES[14], ("one marked rotation group",) * 3, scans=1, recurrence="ONE_EPISODE"),
    # Every deciding test passed. Only the episode evidence or the sign withholds Tier A (r854 finding 1).
    source(15, CLASSES[15], (WEAK,) * 3, evidence=(WEAK,)),
    source(16, CLASSES[16], ("; ".join(CLEAN),) * 3, evidence=CLEAN),
    source(17, CLASSES[17], ("event is a brightening",) * 3),
]


def classes(**n):
    return {name: n.get(name, 0) for name in cfg.CLASSES}


@pytest.fixture
def inputs(tmp_path):
    body = save._encode(("code", {}, "c" * 64, {}, {}, {}, Counter(), Counter())) + b"".join(map(save._encode, SOURCES))
    pin = sha256(body).hexdigest()
    members = {"projection": body, "complete": pin.encode(), "per_source.jsonl": b"",
               "selected": save._encode(dict(projection=pin, comparison="c" * 64))}
    tar = tmp_path / "projection.tar"
    with tarfile.open(tar, "w") as archive:
        for name, raw in sorted(members.items()):
            info = tarfile.TarInfo(name)
            info.size = len(raw)
            archive.addfile(info, io.BytesIO(raw))
    (tmp_path / "tables").mkdir()
    pq.write_table(pa.table({"source_id": list(CLASSES), "candidate_class": [c[2] for c in CLASSES.values()]}), tmp_path / "tables" / "classes.parquet")
    arm = lambda missing, **n: dict(classes=classes(**n), missing=missing)
    control = lambda: dict(n=3, by_policy=dict(historical=arm(1, TIER_B=2), colour64=arm(0, TIER_B=3),
                                               individual=arm(0, TIER_A_COMPLETE=1, TIER_B=2)))
    counts = dict(comparisons_sha256="c" * 64, counts=dict(populations=dict(all=dict(classes=classes(
        **Counter(c[2] for c in CLASSES.values()))))),
        controls=dict(negative_cells=WINDOWS, measured=dict(positive=control(), negative=control()),
                      design=dict(reference=dict(historical="empty", colour64="different", individual="same"))))
    return tar, counts, tmp_path


def test_counts_transitions_and_reasons(inputs):
    report = rc.build(*inputs)
    assert json.loads(json.dumps(report)) == report
    assert report["runlist"]["historical"]["TIER_B"] == 5 and report["runlist"]["historical"]["other_or_no_class"] == 2
    assert report["runlist"]["individual"]["TIER_A_COMPLETE"] == report["runlist"]["individual"]["TIER_A_PARTIAL"] == 1
    assert report["positive"]["historical"] == dict(total=3, TIER_A_COMPLETE=0, TIER_A_PARTIAL=0, TIER_B=2,
                                                    other_or_no_class=1, classes=classes(TIER_B=2), without_class=1)
    assert report["negative_control_windows"] == WINDOWS
    assert report["negative_control_times"] == {"historical": "empty", "colour_reported_only": "different", "individual": "same"}
    assert report["changed_historical_to_individual"] == 2 and report["changed_colour_reported_only_to_individual"] == 1
    assert sum(row["count"] for row in report["transitions"]) == len(CLASSES)
    # Test 6 withholds Tier A only under the historical rule. Several reasons of one source stay together.
    assert dict(reasons=["test_6_failed"], count=1) in report["tier_a_withheld"]["historical"]
    assert dict(reasons=["test_4_not_calibrated"], count=1) in report["tier_a_withheld"]["colour_reported_only"]
    assert not any("test_6" in r for rule in ("colour_reported_only", "individual")
                   for row in report["tier_a_withheld"][rule] for r in row["reasons"])
    only = [["episode_below_five_sigma"], ["event_is_a_brightening"], ["fewer_than_two_clean_scans", "no_repeated_clean_episodes"],
            ["fewer_than_two_marked_scans", "no_repeated_episodes"], ["test_3_failed", "veto:x"]]
    assert report["tier_a_withheld_shared_by_all_rules"] == [dict(reasons=why, count=1) for why in only]


# Examples of every text the gates and the episode evidence record, with the label of the published counts.
@pytest.mark.parametrize("text, name", [
    ("moving_object not testable", "test_3_not_testable"), ("event sign is brightening", "event_is_a_brightening"),
    ("event sign is non_variable_dynamical", "no_photometric_event"), ("event sign not measured", "event_sign_not_measured"),
    ("no positive clean G depth", "no_positive_clean_g_depth"), ("no positive G depth", "no_positive_g_depth"),
    ("claim sign disagreement: detector=dip, legacy_note=brightening, measured=dip", "sign_disagreement"),
    ("sign disagreement with measured clean G depth: claim=dip, measured=brightening", "sign_disagreement"),
    ("no marked transit times", "fewer_than_two_marked_scans"), ("recurrence unavailable", "no_repeated_episodes"),
    ("one episode: marked rotation groups without an intervening valid unmarked transit", "no_repeated_episodes"),
    ("fewer than 2 non-failed original marked scans (1)", "fewer_than_two_clean_scans"),
    ("single episode: fewer than 2 separated episodes", "no_repeated_clean_episodes"),
    ("n_clean_episodes=1 < 2", "no_repeated_clean_episodes"),
    ("n_baseline=4 < MIN_SIGMA_BASELINE=10", "baseline_not_usable"), ("baseline stats unavailable", "baseline_not_usable"),
    ("clean_g_event_depth is not finite positive", "no_positive_clean_g_depth"), ("mark_basis is NONE", "no_mark_basis"),
    ("episode evidence unavailable", "no_episode_evidence"), ("deciding source-level failure", "deciding_test_failed"),
    (tiers.D12_INTERIM_REASON, "blocked_by_d12_interim"),
])
def test_every_recorded_text_has_one_label(text, name):
    assert rc.label(text) == name


@pytest.mark.parametrize("text", ["scan_angle failed later"])
def test_unknown_text_stops(text):
    with pytest.raises(SystemExit, match="unknown reason"):
        rc.label(text)


@pytest.mark.parametrize("change", ["comparison", "published", "closed", "member"])
def test_different_inputs_stop(inputs, change):
    tar, counts, run = inputs
    if change == "comparison":
        counts["comparisons_sha256"] = "d" * 64
    elif change == "closed":
        counts["counts"]["populations"]["all"]["classes"] = classes(TIER_B=7)
    elif change == "published":
        path = run / "tables" / "classes.parquet"
        table = pq.read_table(path).to_pydict()
        table["candidate_class"][0] = "TIER_B"
        pq.write_table(pa.table(table), path)
    else:
        raw = tar.read_bytes()
        tar.write_bytes(raw.replace(b"veto:x", b"veto:y"))
    with pytest.raises(SystemExit, match="rule comparison stopped"):
        rc.build(tar, counts, run)
