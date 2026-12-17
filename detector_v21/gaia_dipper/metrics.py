"""
Statistical metrics, Clopper-Pearson & sky-block clustered CIs, and honest
belegt / verfehlt / unentschieden acceptance verdicts (GOAL.md Section 3).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Literal, Sequence

import numpy as np
from scipy.stats import beta as beta_dist

Verdict = Literal["belegt", "verfehlt", "unentschieden"]


@dataclass(frozen=True)
class RateCI:
    k: int
    n: int
    rate: float
    # One-sided 95% Clopper-Pearson bounds (matches GOAL.md: 0/2995 -> <=0.1%, 0/299 -> <=1%)
    lower_95_onesided: float
    upper_95_onesided: float
    # Two-sided 95% Clopper-Pearson interval
    ci95_low: float
    ci95_high: float
    # Optional sky-block cluster bootstrap bounds (one-sided 95% quantiles)
    n_blocks: int = 0
    block_lower_95: float | None = None
    block_upper_95: float | None = None
    # Explicit block-level zero-event upper 95% bound (1 - 0.05^(1/n_blocks)) so k=0 block risk is never hidden
    block_level_upper_95: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class GateEvaluation:
    name: str
    direction: Literal["upper", "lower"]
    target: float
    metric: RateCI
    verdict: Verdict
    conservative_bound: float
    note: str

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return d


def clopper_pearson_onesided(k: int, n: int, alpha: float = 0.05) -> tuple[float, float]:
    """Exact one-sided (1-alpha) Clopper-Pearson lower and upper bounds."""
    if n <= 0:
        return 0.0, 1.0
    if k < 0 or k > n:
        raise ValueError(f"Invalid binomial counts: k={k}, n={n}")
    lower = 0.0 if k == 0 else float(beta_dist.ppf(alpha, k, n - k + 1))
    upper = 1.0 if k == n else float(beta_dist.ppf(1.0 - alpha, k + 1, n - k))
    return lower, upper


def clopper_pearson_twosided(k: int, n: int, alpha: float = 0.05) -> tuple[float, float]:
    """Exact two-sided (1-alpha) Clopper-Pearson confidence interval."""
    return clopper_pearson_onesided(k, n, alpha=alpha / 2.0)


def block_cluster_bootstrap_rate(
    successes: Sequence[bool] | np.ndarray,
    block_ids: Sequence[Any],
    n_boot: int = 2000,
    seed: int = 12345,
) -> tuple[int, float | None, float | None]:
    """
    Cluster bootstrap over disjoint sky blocks (or base stars) to quantify
    spatial correlation in event/FPR rates. Returns (n_blocks, p05, p95).
    """
    y = np.asarray(successes, dtype=np.int64)
    if len(y) == 0 or len(block_ids) != len(y):
        return 0, None, None

    # Aggregate successes and trials per block
    block_k: dict[Any, int] = {}
    block_n: dict[Any, int] = {}
    for val, bid in zip(y, block_ids):
        block_k[bid] = block_k.get(bid, 0) + int(val)
        block_n[bid] = block_n.get(bid, 0) + 1

    keys = sorted(block_n.keys(), key=str)
    n_blocks = len(keys)
    if n_blocks < 2:
        return n_blocks, None, None

    k_arr = np.array([block_k[b] for b in keys], dtype=np.float64)
    n_arr = np.array([block_n[b] for b in keys], dtype=np.float64)

    rng = np.random.default_rng(seed)
    idx = rng.integers(0, n_blocks, size=(n_boot, n_blocks))
    tot_k = k_arr[idx].sum(axis=1)
    tot_n = n_arr[idx].sum(axis=1)
    rates = np.divide(tot_k, tot_n, out=np.zeros_like(tot_k), where=tot_n > 0)
    return n_blocks, float(np.quantile(rates, 0.05)), float(np.quantile(rates, 0.95))


def compute_rate_ci(
    successes: Sequence[bool] | np.ndarray,
    block_ids: Sequence[Any] | None = None,
    seed: int = 12345,
) -> RateCI:
    y = np.asarray(successes, dtype=bool)
    n = int(len(y))
    k = int(np.sum(y))
    rate = float(k / n) if n > 0 else 0.0
    lo1, hi1 = clopper_pearson_onesided(k, n, alpha=0.05)
    lo2, hi2 = clopper_pearson_twosided(k, n, alpha=0.05)

    n_blocks = 0
    blo: float | None = None
    bhi: float | None = None
    blk_lvl_hi: float | None = None
    if block_ids is not None and n > 0:
        n_blocks, blo, bhi = block_cluster_bootstrap_rate(y, block_ids, seed=seed)
        if n_blocks > 0:
            # Count distinct blocks having >=1 positive event
            pos_blocks = len({b for val, b in zip(y, block_ids) if val})
            _, blk_lvl_hi = clopper_pearson_onesided(pos_blocks, n_blocks, alpha=0.05)

    return RateCI(
        k=k,
        n=n,
        rate=rate,
        lower_95_onesided=lo1,
        upper_95_onesided=hi1,
        ci95_low=lo2,
        ci95_high=hi2,
        n_blocks=n_blocks,
        block_lower_95=blo,
        block_upper_95=bhi,
        block_level_upper_95=blk_lvl_hi,
    )


def compute_equal_weighted_recall_ci(
    cell_outcomes: dict[str, tuple[Sequence[bool], Sequence[Any]]],
    n_mc: int = 20000,
    n_boot: int = 2000,
    seed: int = 12345,
) -> RateCI:
    """
    GOAL.md Section 3 & Astra P0 #4:
    Equal-weighted (1/3 per duration, 1/2 per sign = equal across all cells)
    conditional recall estimator over independent base-star cells.

    Computes:
      - Exact equal-weighted point estimate: mean_c (k_c / n_c)
      - Conservative one-sided 95% lower bound via exact Clopper-Pearson-consistent
        independent Beta(k_c, n_c - k_c + 1) draws averaged equally across cells
      - Conservative one-sided 95% upper bound via Beta(k_c + 1, n_c - k_c) draws
      - Stratified sky-block bootstrap 95% bounds across cells.
    """
    keys = sorted(cell_outcomes.keys())
    if not keys:
        return RateCI(0, 0, 0.0, 0.0, 1.0, 0.0, 1.0)

    k_tot = 0
    n_tot = 0
    cell_rates: list[float] = []
    cell_kn: list[tuple[int, int]] = []
    all_blocks: set[Any] = set()

    has_empty_cell = False
    for key in keys:
        y = np.asarray(cell_outcomes[key][0], dtype=bool)
        blks = cell_outcomes[key][1]
        n_c = int(len(y))
        k_c = int(np.sum(y))
        k_tot += k_c
        n_tot += n_c
        all_blocks.update(blks)
        if n_c == 0:
            has_empty_cell = True
        else:
            cell_rates.append(float(k_c / n_c))
            cell_kn.append((k_c, n_c))

    if has_empty_cell:
        # Empty duration/sign cell makes equal-weighted estimator unidentifiable -> conservative failure
        return RateCI(k_tot, n_tot, 0.0, 0.0, 1.0, 0.0, 1.0, n_blocks=len(all_blocks))

    eq_rate = float(np.mean(cell_rates))
    rng = np.random.default_rng(seed)

    # Conservative lower-tail draws: Beta(k, n-k+1) has exact 5% quantile = Clopper-Pearson lower 95%
    lo_draws = np.zeros(n_mc, dtype=np.float64)
    hi_draws = np.zeros(n_mc, dtype=np.float64)
    w = 1.0 / len(cell_kn)
    for k_c, n_c in cell_kn:
        lo_c = np.zeros(n_mc) if k_c == 0 else rng.beta(k_c, n_c - k_c + 1, size=n_mc)
        hi_c = np.ones(n_mc) if k_c == n_c else rng.beta(k_c + 1, n_c - k_c, size=n_mc)
        lo_draws += w * lo_c
        hi_draws += w * hi_c

    lo_95 = float(np.quantile(lo_draws, 0.05))
    hi_95 = float(np.quantile(hi_draws, 0.95))
    ci_lo = float(np.quantile(lo_draws, 0.025))
    ci_hi = float(np.quantile(hi_draws, 0.975))

    # Stratified sky-block cluster bootstrap
    block_list = sorted(all_blocks, key=str)
    n_blocks = len(block_list)
    blo: float | None = None
    bhi: float | None = None
    if n_blocks >= 2:
        blk_to_idx = {b: i for i, b in enumerate(block_list)}
        cell_bk = []
        cell_bn = []
        for key in keys:
            y = np.asarray(cell_outcomes[key][0], dtype=np.int64)
            blks = cell_outcomes[key][1]
            bk = np.zeros(n_blocks, dtype=np.float64)
            bn = np.zeros(n_blocks, dtype=np.float64)
            for val, b in zip(y, blks):
                bi = blk_to_idx[b]
                bk[bi] += int(val)
                bn[bi] += 1.0
            cell_bk.append(bk)
            cell_bn.append(bn)
        idx = rng.integers(0, n_blocks, size=(n_boot, n_blocks))
        boot_eq = np.zeros(n_boot, dtype=np.float64)
        valid_boot = np.ones(n_boot, dtype=bool)
        for bk, bn in zip(cell_bk, cell_bn):
            tk = bk[idx].sum(axis=1)
            tn = bn[idx].sum(axis=1)
            valid_boot &= tn > 0
            boot_eq += w * np.divide(tk, tn, out=np.zeros_like(tk), where=tn > 0)
        if np.any(valid_boot):
            blo = float(np.quantile(boot_eq[valid_boot], 0.05))
            bhi = float(np.quantile(boot_eq[valid_boot], 0.95))

    return RateCI(
        k=k_tot,
        n=n_tot,
        rate=eq_rate,
        lower_95_onesided=lo_95,
        upper_95_onesided=hi_95,
        ci95_low=ci_lo,
        ci95_high=ci_hi,
        n_blocks=n_blocks,
        block_lower_95=blo,
        block_upper_95=bhi,
    )


def evaluate_upper_bound_gate(
    name: str,
    target_max: float,
    rate_ci: RateCI,
    min_independent_n: int = 1,
) -> GateEvaluation:
    """
    Evaluate goal: true rate <= target_max at 95% confidence.
    Uses conservative upper bound = max(exact Clopper-Pearson upper 95%, block bootstrap upper 95%).
    """
    if rate_ci.n == 0:
        return GateEvaluation(
            name=name,
            direction="upper",
            target=target_max,
            metric=rate_ci,
            verdict="unentschieden",
            conservative_bound=1.0,
            note="n=0 (keine auswertbaren Fälle)",
        )

    upper = rate_ci.upper_95_onesided
    if rate_ci.block_upper_95 is not None:
        upper = max(upper, rate_ci.block_upper_95)

    lower = rate_ci.lower_95_onesided
    if rate_ci.block_lower_95 is not None:
        lower = min(lower, rate_ci.block_lower_95)

    if rate_ci.n < min_independent_n:
        verdict: Verdict = "verfehlt" if lower > target_max else "unentschieden"
        note = (
            f"Zu wenige unabhängige Fälle (n={rate_ci.n} < {min_independent_n}); "
            f"Punkt={rate_ci.rate:.4%}, konserv. 95%-Obergrenze={upper:.4%}"
        )
        return GateEvaluation(name, "upper", target_max, rate_ci, verdict, upper, note)

    if upper <= target_max:
        verdict = "belegt"
        note = f"95%-Obergrenze {upper:.4%} <= Ziel {target_max:.4%} (k={rate_ci.k}/{rate_ci.n})"
    elif lower > target_max:
        verdict = "verfehlt"
        note = f"95%-Untergrenze {lower:.4%} > Ziel {target_max:.4%} (k={rate_ci.k}/{rate_ci.n})"
    else:
        verdict = "unentschieden"
        note = (
            f"Konfidenzbereich schneidet Ziel {target_max:.4%} "
            f"(Punkt={rate_ci.rate:.4%}, 95%-Obergrenze={upper:.4%}, k={rate_ci.k}/{rate_ci.n})"
        )
    return GateEvaluation(name, "upper", target_max, rate_ci, verdict, upper, note)


def evaluate_lower_bound_gate(
    name: str,
    target_min: float,
    rate_ci: RateCI,
) -> GateEvaluation:
    """
    Evaluate goal: true rate >= target_min at 95% confidence.
    Uses conservative lower bound = min(exact Clopper-Pearson lower 95%, block bootstrap lower 95%).
    """
    if rate_ci.n == 0:
        return GateEvaluation(
            name=name,
            direction="lower",
            target=target_min,
            metric=rate_ci,
            verdict="unentschieden",
            conservative_bound=0.0,
            note="n=0 (keine abgetasteten Injektionen)",
        )

    lower = rate_ci.lower_95_onesided
    if rate_ci.block_lower_95 is not None:
        lower = min(lower, rate_ci.block_lower_95)

    upper = rate_ci.upper_95_onesided
    if rate_ci.block_upper_95 is not None:
        upper = max(upper, rate_ci.block_upper_95)

    if lower >= target_min:
        verdict: Verdict = "belegt"
        note = f"95%-Untergrenze {lower:.4%} >= Ziel {target_min:.4%} (k={rate_ci.k}/{rate_ci.n})"
    elif upper < target_min:
        verdict = "verfehlt"
        note = f"95%-Obergrenze {upper:.4%} < Ziel {target_min:.4%} (k={rate_ci.k}/{rate_ci.n})"
    else:
        verdict = "unentschieden"
        note = (
            f"Konfidenzbereich schneidet Ziel {target_min:.4%} "
            f"(Punkt={rate_ci.rate:.4%}, 95%-Untergrenze={lower:.4%}, k={rate_ci.k}/{rate_ci.n})"
        )
    return GateEvaluation(name, "lower", target_min, rate_ci, verdict, lower, note)


def reporting_load_summary(
    n_reported_unique: int,
    n_eligible: int,
    triage_budget_per_10k: int = 10,
) -> dict[str, Any]:
    """Uncapped dossier reporting load per 10,000 eligible sources + triage queue split."""
    if n_eligible <= 0:
        return {
            "n_eligible": 0,
            "n_reported_unique": 0,
            "uncapped_per_10k": 0.0,
            "triage_budget_count": 0,
            "immediate_triage_count": 0,
            "queued_count": 0,
        }
    rate_per_10k = 10000.0 * n_reported_unique / n_eligible
    budget_n = max(1, int(np.floor(triage_budget_per_10k * n_eligible / 10000.0)))
    immediate = min(n_reported_unique, budget_n)
    queued = max(0, n_reported_unique - immediate)
    return {
        "n_eligible": int(n_eligible),
        "n_reported_unique": int(n_reported_unique),
        "uncapped_per_10k": float(rate_per_10k),
        "triage_budget_per_10k": int(triage_budget_per_10k),
        "triage_budget_count": int(budget_n),
        "immediate_triage_count": int(immediate),
        "queued_count": int(queued),
    }
