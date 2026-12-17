import ast
import atexit
from contextlib import contextmanager
import gc
import math
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

import pytest

from cloud import launch
from tools.backup_manifest import RUN_SCRATCH, SCRATCH_ROOTS

# r675 LOW 1: import the shared pin-state helper before any test runs. It keeps the real subprocess.Popen for its git ancestor
# check; a first import inside a test whose fixture has replaced Popen (no_wire in test_egress_policy) kept the stub for every
# later test of the process (test_moving_objects failed after test_egress_policy in a targeted run).
try:
    import _pin_state  # noqa: E402,F401
except ModuleNotFoundError as exc:  # nested runs load this file as the plugin tests.conftest without tests/ on sys.path
    if exc.name != "_pin_state":
        raise


REPO = Path(__file__).resolve().parents[1]
# technical: 0.2 s max watchdog poll interval for per-test timeout checks; cannot change a result because it only bounds timeout detection latency.
_TIMEOUT_POLL_MAX_S = 0.2
_MONOTONIC = time.monotonic


class _SuiteHygienePlugin:
    """Enforce per-test timeouts and record machine-readable session counts for tools/run_suite.sh."""

    def __init__(self, config, timeout_s, summary_path):
        self.config, self.timeout_s = config, timeout_s
        self.summary_path = Path(summary_path) if summary_path else None
        self.is_worker = hasattr(config, "workerinput")
        self.collected, self.collect_errors, self.collection_mismatch = None, 0, 0
        self._lock, self._stop = threading.Lock(), threading.Event()
        self._deadline = self._deadline_label = self._deadline_msg = None
        self._prev_usr1 = self._prev_term = self._watchdog = None
        self._main_tid = threading.get_ident()
        if threading.current_thread() is threading.main_thread():
            if self.timeout_s > 0 and hasattr(signal, "SIGUSR1") and hasattr(signal, "pthread_kill"):
                self._prev_usr1 = signal.signal(signal.SIGUSR1, self._on_sigusr1)
                self._watchdog = threading.Thread(target=self._watch, daemon=True)
                self._watchdog.start()
            if self.summary_path is not None and not self.is_worker:
                self._prev_term = signal.signal(signal.SIGTERM, self._on_sigterm)

    def _watch(self):
        poll_s = min(_TIMEOUT_POLL_MAX_S, max(0.01, self.timeout_s / 4.0))
        while not self._stop.wait(poll_s):
            with self._lock:
                if self._deadline is not None and _MONOTONIC() >= self._deadline:
                    self._deadline = None
                    self._deadline_msg = f"Per-test timeout exceeded ({self.timeout_s:g}s) during {self._deadline_label}"
                    signal.pthread_kill(self._main_tid, signal.SIGUSR1)

    def _on_sigusr1(self, signum, frame):
        msg = self._deadline_msg
        if msg is not None:
            self._deadline_msg = None
            pytest.fail(msg)

    def _on_sigterm(self, signum, frame):
        raise KeyboardInterrupt("Suite terminated by SIGTERM")

    def pytest_unconfigure(self, config):
        self._stop.set()
        if self._watchdog is not None:
            self._watchdog.join(timeout=1.0)
            self._watchdog = None
        if threading.current_thread() is threading.main_thread():
            if self._prev_usr1 is not None:
                signal.signal(signal.SIGUSR1, self._prev_usr1)
                self._prev_usr1 = None
            if self._prev_term is not None:
                signal.signal(signal.SIGTERM, self._prev_term)
                self._prev_term = None

    @contextmanager
    def _timed_phase(self, item, phase):
        if self.timeout_s <= 0 or self._prev_usr1 is None:
            yield
            return
        with self._lock:
            self._deadline_msg, self._deadline_label = None, f"{phase}: {item.nodeid}"
            self._deadline = _MONOTONIC() + self.timeout_s
        try:
            yield
        finally:
            with self._lock:
                self._deadline = self._deadline_msg = None

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_setup(self, item):
        with self._timed_phase(item, "setup"):
            yield

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_call(self, item):
        with self._timed_phase(item, "call"):
            yield

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_teardown(self, item):
        with self._timed_phase(item, "teardown"):
            yield

    def _write_summary(self, *, passed=0, failed=0, skipped=0, errors=0, finished=0, exitstatus=0):
        if self.is_worker or self.summary_path is None:
            return
        collected = 0 if self.collected is None else self.collected
        tmp = self.summary_path.with_suffix(".tmp")
        tmp.write_text(
            f"passed={passed}\nfailed={failed}\nskipped={skipped}\nerrors={errors}\n"
            f"collected={collected}\ncollect_errors={self.collect_errors}\n"
            f"collection_mismatch={self.collection_mismatch}\nfinished={finished}\nexitstatus={int(exitstatus)}\n",
            encoding="utf-8",
        )
        os.replace(tmp, self.summary_path)

    def pytest_collectreport(self, report):
        if not self.is_worker and report.failed:
            self.collect_errors += 1

    def pytest_collection_finish(self, session):
        if not self.is_worker and self.summary_path is not None:
            self.collected = len(session.items)
            self._write_summary(finished=0)

    @pytest.hookimpl(optionalhook=True)
    def pytest_xdist_node_collection_finished(self, node, ids):
        if not self.is_worker and self.summary_path is not None:
            if self.collected is not None and self.collected != len(ids):
                self.collection_mismatch = 1
            self.collected = len(ids)
            self._write_summary(finished=0)

    def pytest_sessionfinish(self, session, exitstatus):
        if self.is_worker or self.summary_path is None:
            return
        tr = self.config.pluginmanager.get_plugin("terminalreporter")
        stats = tr.stats if tr is not None else {}
        item_count = lambda key: sum(1 for r in stats.get(key, ()) if isinstance(r, pytest.TestReport))
        self._write_summary(
            passed=item_count("passed"), failed=item_count("failed"),
            skipped=item_count("skipped"), errors=len(stats.get("error", ())),
            finished=1, exitstatus=int(exitstatus),
        )


def _parse_timeout_env():
    raw = os.environ.get("SUITE_TEST_TIMEOUT_S", "").strip()
    if not raw:
        return 0.0
    try:
        value = float(raw)
    except ValueError as exc:
        raise pytest.UsageError(f"Invalid SUITE_TEST_TIMEOUT_S: {raw!r}") from exc
    if not math.isfinite(value) or value < 0:
        raise pytest.UsageError(f"Invalid SUITE_TEST_TIMEOUT_S: {raw!r}")
    return value

# Technical: deterministic slowest-first priority list (from base_run1.log durations) so xdist -n 4
# starts the longest tests at t=0 instead of straggling at the end; affects scheduling order only.
_SLOW_TEST_PRIORITY = {
    node: rank
    for rank, node in enumerate((
        "tests/test_egress_policy.py::test_scratch_consumers_pass_in_fresh_serial_process",
        "tests/test_run_class.py::test_medium1_probe_end_to_end_rebuild_through_tables_and_all_builders",
        "tests/test_dza_runlist_pilot.py::test_committed_dza_pilot_approval_verifies_reviewed_code_binding",
        "tests/test_rebuild_subset.py::test_rebuild_sh_probe_propagates_targets_end_to_end",
        "tests/test_scan57k.py::test_all_stars_frozen_decode_and_spawned_v1_keep_original_marks",
        "tests/test_calibration_approval_records.py::test_checks_pass_when_unrelated_tracked_file_is_added_and_removed",
        "tests/test_archival.py::test_review_nightly_period_recovers_box_and_sine",
        "tests/test_tier_consumers.py::test_g_standalone_module_imports_no_cycles",
        "tests/test_shard_steps.py::test_legacy_merge_matches_unsharded_packet_bytes",
        "tests/test_archival.py::test_review_nightly_aperiodic_dipper_with_upward_outlier",
        "tests/test_ztf_z3_count.py::test_r357_m1_code_version_covers_verify_path_and_guards_new_modules",
        "tests/test_ztf_z3_count.py::test_r308_spawned_multiprocessing_workers_2_matches_single_worker_and_resumes",
        "tests/test_acquisition_progress.py::test_snapshot_acquire_publish_and_restore_loops",
        "tests/test_ke_scope_registry.py::test_q1_and_ke_access_sites_are_classified",
        "tests/test_calibration.py::test_staged_bundle_verification_and_candidate_filtering",
        "tests/test_scan57k.py::test_frozen_replay_publishes_actual_harvester_score_and_filters_only_after_scoring",
        "tests/test_egress_policy.py::test_repository_uses_only_existing_egress_attributes",
        "tests/test_event_log.py::test_r307_repo_wide_no_heading_parsing_in_receipt_checks_and_manual_guard",
        "tests/test_dza_runlist_pilot.py::test_pilot_real_multi_group_tile_and_policy_stop",
        "tests/test_calibration_approval_records.py::test_checks_pass_in_export_without_git",
        "tests/test_ztf_z3_count.py::test_matching_propagation_ambiguity_unpropagated_veto_and_period_aliases",
        "tests/test_fetch_esa_full.py::test_sso_kill_during_scan_leaves_no_scratch_in_the_rebuild_tree",
    ))
}


def pytest_collection_modifyitems(items):
    default_rank = len(_SLOW_TEST_PRIORITY)
    items.sort(key=lambda item: _SLOW_TEST_PRIORITY.get(item.nodeid.split("[", 1)[0], default_rank))


def pytest_configure(config):
    config.addinivalue_line("markers", "red_baseline: baseline-failing scientific red test on parent commit")
    config.addinivalue_line("markers", "post_fix_property: post-fix invariant property test")
    config.addinivalue_line(
        "markers",
        "requires_git: test inspects real repository Git history and skips cleanly in a Git-free VM archive",
    )
    config.addinivalue_line(
        "markers",
        "real_data: test exercises real staged bucket files via env vars and skips with declared bucket URI when absent",
    )
    timeout_s = _parse_timeout_env()
    summary_path = "" if hasattr(config, "workerinput") else os.environ.pop("SUITE_SUMMARY_PATH", "").strip()
    if (timeout_s > 0 or summary_path) and not config.pluginmanager.has_plugin("suite_hygiene"):
        config.pluginmanager.register(_SuiteHygienePlugin(config, timeout_s, summary_path), name="suite_hygiene")
    if getattr(config.option, "numprocesses", None) and getattr(config.option, "dist", None) == "load":
        config.option.dist = "worksteal"


def pytest_runtest_setup(item):
    if item.get_closest_marker("requires_git") is not None and not (REPO / ".git").exists():
        pytest.skip("Git repository required (skipped in Git-free VM archive)")


@pytest.fixture(params=[
    pytest.param((machine, spot), id=f"{machine}-{'spot' if spot else 'on-demand'}")
    for spot, prices in ((True, launch.SPOT_HOURLY_EUR), (False, launch.HOURLY_EUR))
    for machine in sorted(prices)
])
def priced_vm(request):
    return request.param


def write_release_manifest(folder):
    """Write a minimal valid RELEASE run_manifest.json for offline consumer unit tests."""
    from tools.run_class import RUN_CLASS_RELEASE, RUN_MANIFEST_NAME, build_run_manifest_bytes

    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / RUN_MANIFEST_NAME
    path.write_bytes(build_run_manifest_bytes(RUN_CLASS_RELEASE, {}))
    return path


def set_scratch_environment(root, monkeypatch):
    for name in (RUN_SCRATCH, *SCRATCH_ROOTS):
        monkeypatch.delenv(name, raising=False)
    for name in ("TMPDIR", "TEMP", "TMP"):
        monkeypatch.setenv(name, root)
    monkeypatch.setattr(tempfile, "tempdir", root)


@pytest.fixture(scope="session", autouse=True)
def _private_scratch_parent(tmp_path_factory):
    # Some callers protect tmp_path.parent as well as tmp_path itself.
    root = tempfile.mkdtemp(prefix="private-scratch-", dir=tmp_path_factory.getbasetemp().parent)
    # Libraries can register exit handlers that still need their scratch files.
    atexit.register(shutil.rmtree, root)
    with pytest.MonkeyPatch.context() as monkeypatch:
        # Module-scoped test setup runs before the per-test scratch fixture.
        set_scratch_environment(root, monkeypatch)
        yield root


@pytest.fixture(autouse=True)
def private_scratch(_private_scratch_parent, monkeypatch):
    """Keep scratch outside test data trees and independent of the runner's configuration."""
    root = tempfile.mkdtemp(dir=_private_scratch_parent)
    set_scratch_environment(root, monkeypatch)
    return Path(root)


@pytest.fixture(autouse=True)
def synthetic_scratch_capacity(monkeypatch):
    """Keep cloud worker scratch checks independent of the test host's disk capacity."""
    capacity = 200 * 10**9
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(total=capacity, used=0, free=capacity))


def clear_router_cache():
    # The classifier-only test environment does not install acquisition dependencies.
    router = sys.modules.get("cat1.fetch_routed")
    if router is not None:
        router._configured.cache_clear()


@pytest.fixture(autouse=True)
def isolate_bucket_routing(monkeypatch):
    """A cloud rebuild's environment must not opt offline tests into live acquisition."""
    monkeypatch.delenv("REBUILD_BUCKET_SOURCE", raising=False)
    monkeypatch.delenv("REBUILD_DZA_STAGE2_SOURCE", raising=False)
    monkeypatch.delenv("REBUILD_DZA_STAGE2_PLAN_SOURCE", raising=False)
    # Tests that deliberately enable routing must not share clients or budgets.
    clear_router_cache()
    yield
    clear_router_cache()


@pytest.fixture
def pinned_villanova_outage(tmp_path, monkeypatch):
    """Simulate a reviewed pin in memory. All HTTP in its tests is intercepted."""
    import hashlib
    import json

    from cat1 import egress

    path = tmp_path / "research/synthetic_villanova_outage.json"
    path.parent.mkdir()
    path.write_text(json.dumps(dict(observed_utc="2026-12-06T15:00:00Z", error="Synthetic timeout")),
                    encoding="utf-8")
    monkeypatch.setattr(egress, "ROOT", tmp_path)
    monkeypatch.setattr(egress, "VILLANOVA_OUTAGE_PIN",
                        (path.relative_to(tmp_path).as_posix(), hashlib.sha256(path.read_bytes()).hexdigest()))
    return path


def synthetic_comparison_inputs(**changes):
    from cat1.archival.adapters import ztf

    return dict(rule=ztf.COMPARISON_RULE, excluded_object_count=0, comparison_crosswalk_sha256="b" * 64,
                bad_nights_sha256=ztf.NO_BAD_NIGHTS, candidates_sha256="c" * 64, campaign_sha256="d" * 64,
                pool_sha256="e" * 64) | changes


def with_synthetic_ka(rule):
    """Supply deterministic, synthetic approvals to older numerical fixtures."""
    from cat1.archival import match

    if rule["status"] != match.OWNER_APPROVED:
        return rule
    surveys = ("synthetic", "unobserved", "other", "a", "b", "wise", "ps1", "ogle", "atlas", "tess", "ztf")
    digest = match.settings_digest(rule)
    rates = dict(false_match=dict(hits=0, total=1000), recovery=dict(hits=500, total=500))
    from cat1.calibration.scope import stamp_g_edges

    records = {}
    for survey in surveys:
        track = "any_time" if survey in match.KA_ANY_TIME_ONLY_SURVEYS else "contemporaneous"
        records[survey] = stamp_g_edges(dict(calibration="KA", survey=survey, settings_sha256=digest, **rates))
        if survey == "ztf":
            from cat1.calibration.inputs import ka_cell_scope, ka_cells_sha256

            cells = [[5, 1]]
            records[survey].update(comparison_floor_not_testable=0, comparison_inputs=synthetic_comparison_inputs(),
                                   ka_area=ka_cell_scope(cells, ka_cells_sha256(cells)))
        if match.adaptive(rule):
            records[survey].update(required_track=track, **{track: rates})
    return dict(rule, ka_passes=records)


def historical_unconfigured_rule():
    """The pre-KA diagnostic may still be exercised with unset thresholds."""
    from cat1.config import ARCHIVAL_RULE

    return dict(ARCHIVAL_RULE, status="PROPOSED", time_tolerance_days=None)


def pin_synthetic_photometry(data, *, k4=17.):
    """Pin a synthetic receipt and tag the synthetic test product with its digest."""
    import hashlib
    import json

    from cat1 import artefact_tests as a, config

    content = json.dumps(dict(bprp_pass_sigma=4.05, g_edges=config.CALIBRATION_G_EDGES,
                              g_coverage={"K4": k4, "K5": None, "K6": config.CALIBRATION_G_EDGES[-1]})).encode()
    digest = hashlib.sha256(content).hexdigest()
    a.install_calibration(data, content, digest)
    (data / "tests/summary.json").write_text(json.dumps(dict(calibration_sha256=digest, af_active=False,
        test2_rule=config.TEST2_EPOCH_ASTROMETRY_RULE)), encoding="utf-8")


@pytest.fixture
def synthetic_k5_receipt():
    """Valid receipt structure for offline plumbing tests, not a calibration result."""
    from dataclasses import asdict
    import json

    from cat1 import artefact_tests as a, config as cfg
    from cat1.calibration import K1_PROPOSAL_SHA256, K1_PROPOSED_CHOICES

    signal = cfg.K5_MIN_SIGNAL_ARTEFACT_N
    upper = cfg.CALIBRATION_G_EDGES[-1]
    k5 = dict(calibration="K5", max_g=upper, g_edges=cfg.CALIBRATION_G_EDGES, settings=asdict(a.AFRule(max_scatter_ratio=1.0)),
              outcome_counts=dict(real={a.PASSED: signal}, injected={a.PASSED: signal},
                                  artefact={a.FAILED: signal}, null={a.PASSED: cfg.K5_MIN_NULL_N}))
    return json.dumps(dict(k5=k5, dpac_reproduced=False, bprp_pass_sigma=4.05,
                           proposal_sha256=K1_PROPOSAL_SHA256, proposed_choices=K1_PROPOSED_CHOICES,
                           g_edges=cfg.CALIBRATION_G_EDGES, g_coverage=dict(K4=upper, K5=upper, K6=upper))).encode()


class _FrozenASTList(list):
    """Immutable list subclass used inside cached ASTs so ast.iter_child_nodes keeps working."""

    def _deny(self, *args, **kwargs):
        raise TypeError("cached AST list is immutable")

    append = extend = insert = pop = remove = clear = reverse = sort = _deny
    __setitem__ = __delitem__ = __iadd__ = __imul__ = _deny


_FROZEN_AST_CLASSES: dict[type[ast.AST], type[ast.AST]] = {}
_FROZEN_AST_CLASS_SET: set[type[ast.AST]] = set()


def _forbid_ast_mutation(self, name, *args):
    raise TypeError(f"cached AST node {type(self).__name__} is immutable")


def _frozen_ast_class(cls: type[ast.AST]) -> type[ast.AST]:
    if cls in _FROZEN_AST_CLASS_SET:
        return cls
    frozen = _FROZEN_AST_CLASSES.get(cls)
    if frozen is None:
        frozen = type(cls.__name__, (cls,), {"__setattr__": _forbid_ast_mutation, "__delattr__": _forbid_ast_mutation})
        _FROZEN_AST_CLASSES[cls] = frozen
        _FROZEN_AST_CLASS_SET.add(frozen)
    return frozen


def _freeze_ast_list(raw_list: list, stack: list[ast.AST]) -> _FrozenASTList:
    items = []
    for item in raw_list:
        if isinstance(item, ast.AST):
            icls = type(item)
            # Keep 0-field/0-attribute AST singletons (ast.Load, ast.Lt, ast.Add, ...) as exact core classes.
            if icls._fields or icls._attributes:
                stack.append(item)
            items.append(item)
        elif type(item) is list:
            items.append(_freeze_ast_list(item, stack))
        else:
            items.append(item)
    return _FrozenASTList(items)


def _freeze_ast(tree: ast.AST) -> ast.AST:
    """Freeze every node and list field in tree in place while preserving exact 0-field AST singleton types."""
    stack = [tree]
    while stack:
        node = stack.pop()
        cls = type(node)
        if cls in _FROZEN_AST_CLASS_SET or (not cls._fields and not cls._attributes):
            continue
        for field in node._fields:
            val = getattr(node, field, None)
            if type(val) is list:
                object.__setattr__(node, field, _freeze_ast_list(val, stack))
            elif isinstance(val, ast.AST):
                vcls = type(val)
                if vcls._fields or vcls._attributes:
                    stack.append(val)
        object.__setattr__(node, "__class__", _frozen_ast_class(cls))
    return tree


# technical: 1024-entry bounded immutable AST cache keyed on exact Python source content;
# cannot change a result because valid ast.Module trees are deterministic functions of source content,
# every cached node and list field is frozen against in-place mutation, and SyntaxError paths are never cached.
_AST_SOURCE_CACHE_MAX = 1024
# technical: freeze cached AST nodes into CPython's permanent GC generation after >=32 new entries
# so gc.collect() in later tests (e.g. cat1/scan57k.py) does not rescan ~1.3M immutable AST nodes;
# cannot change any test result because ASTs are acyclic and new objects remain GC-tracked.
_AST_SOURCE_CACHE_GC_FREEZE_STEP = 32
_AST_SOURCE_CACHE: dict[str | bytes, ast.AST] = {}
_AST_SOURCE_CACHE_FROZEN_N = 0


@pytest.hookimpl(hookwrapper=True, trylast=True)
def pytest_runtest_teardown(item, nextitem):
    yield
    global _AST_SOURCE_CACHE_FROZEN_N
    cached_n = len(_AST_SOURCE_CACHE)
    if cached_n < _AST_SOURCE_CACHE_FROZEN_N:
        _AST_SOURCE_CACHE_FROZEN_N = cached_n
    elif cached_n - _AST_SOURCE_CACHE_FROZEN_N >= _AST_SOURCE_CACHE_GC_FREEZE_STEP:
        gc.collect()
        gc.freeze()
        _AST_SOURCE_CACHE_FROZEN_N = cached_n


def cached_parse_source(source: str | bytes, filename: str = "<unknown>") -> ast.AST:
    """Parse Python source into an immutable AST, caching by exact source content."""
    tree = _AST_SOURCE_CACHE.get(source)
    if tree is None:
        tree = _freeze_ast(ast.parse(source, filename=filename))
        if len(_AST_SOURCE_CACHE) >= _AST_SOURCE_CACHE_MAX:
            _AST_SOURCE_CACHE.clear()
        _AST_SOURCE_CACHE[source] = tree
    return tree


def cached_parse_python(path, *, encoding: str = "utf-8", filename: str | None = None) -> tuple[str, ast.AST]:
    """Read a Python file fresh from disk and return (source_text, immutable AST)."""
    p = Path(path)
    source = p.read_text(encoding=encoding)
    return source, cached_parse_source(source, str(p) if filename is None else filename)


def write_synthetic_dr4_binary(data):
    """Constructed (C) all-negative Gaia DR4 binary rows for every candidates/candidates source (ebcol1)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from cat1 import dr4_binary, tables

    ids = sorted(set(pq.read_table(Path(data) / "candidates/candidates.parquet", columns=["source_id"])["source_id"].to_pylist()))
    rows = [dict(source_id=sid, gaia_dr4_veb=False, gaia_dr4_veb_period_d=None, gaia_dr4_nss_solution_types=None,
                 gaia_dr4_vcr_ecl=False, gaia_dr4_astrometry_origin="all_source_astrometry",
                 gaia_dr4_known_binary_any=False) for sid in ids]
    path = Path(data) / tables.DR4_BINARY
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=dr4_binary.SCHEMA), path)
