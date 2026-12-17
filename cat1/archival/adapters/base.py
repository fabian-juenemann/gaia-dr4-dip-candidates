"""Survey adapter contract, registry, deterministic fixture and bucket-first routing."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from functools import total_ordering

import pyarrow as pa
import pyarrow.compute as pc

from .. import schema as s


@total_ordering
@dataclass(frozen=True)
class Window:
    """Nominal observing window in Gaia days, not a claim of continuous cadence."""

    data_release: str
    field_id: str
    instrument_band: str
    start_gaia: float
    end_gaia: float
    bright_limit_mag: float | None = None
    faint_limit_mag: float | None = None
    target_mag: float | None = None
    comparison_scatter_fraction: float | None = None
    photometry_id: str | None = None
    partial_inventory: bool | None = None
    contemporaneous: bool | None = None
    flux_deblended: bool | None = None
    requires_empirical_noise: bool | None = None
    magnitude_limits_are_proxies: bool | None = None
    saturated: bool | None = None
    crowdsap: float | None = None

    def __post_init__(self):
        if (not all(s.text(part) for part in self.product)
                or not s.finite(self.start_gaia) or not s.finite(self.end_gaia)
                or self.end_gaia < self.start_gaia):
            raise ValueError("Invalid archival coverage window")
        if (any(value is not None and not s.finite(value)
                for value in (self.bright_limit_mag, self.faint_limit_mag, self.target_mag))
                or (self.saturated is not None and type(self.saturated) is not bool)
                or (self.bright_limit_mag is not None and self.faint_limit_mag is not None
                    and self.bright_limit_mag >= self.faint_limit_mag)
                or (self.comparison_scatter_fraction is not None
                    and (not s.finite(self.comparison_scatter_fraction) or self.comparison_scatter_fraction < 0))):
            raise ValueError("Invalid archival magnitude limits or comparison scatter")
        if ((self.photometry_id is not None and not s.text(self.photometry_id))
                or any(value is not None and type(value) is not bool for value in
                       (self.partial_inventory, self.contemporaneous, self.flux_deblended,
                        self.requires_empirical_noise, self.magnitude_limits_are_proxies))
                or (self.flux_deblended and self.photometry_id is None)):
            raise ValueError("Invalid archival coverage scope or extraction metadata")
        if self.crowdsap is not None and not (s.finite(self.crowdsap) and 0 <= self.crowdsap <= 1):
            raise ValueError("CROWDSAP must be a fraction")

    def __lt__(self, other):
        if not isinstance(other, Window):
            return NotImplemented

        def key(window):
            metadata = tuple(getattr(window, name) for name, _ in (*s.COVERAGE_MAG_FIELDS, *s.COVERAGE_SCOPE_FIELDS))
            return (*window.product, window.start_gaia, window.end_gaia,
                    *((value is not None, value) for value in metadata))

        return key(self) < key(other)

    @property
    def product(self):
        return self.data_release, self.field_id, self.instrument_band

    def applies_to(self, photometry_id):
        return self.photometry_id is None or self.photometry_id == photometry_id

    def has_empirical_noise(self, target_scatter):
        return not self.requires_empirical_noise or (
            s.positive(target_scatter) and s.positive(self.comparison_scatter_fraction))

    @property
    def magnitude_status(self):
        if self.saturated:
            return "SATURATED"
        if self.target_mag is not None:
            if self.bright_limit_mag is not None and (
                self.target_mag < self.bright_limit_mag
                or (self.magnitude_limits_are_proxies and self.target_mag == self.bright_limit_mag)
            ):
                return "BRIGHTER_THAN_LIMIT"
            if self.faint_limit_mag is not None and (
                self.target_mag > self.faint_limit_mag
                or (self.magnitude_limits_are_proxies and self.target_mag == self.faint_limit_mag)
            ):
                return "FAINTER_THAN_LIMIT"
            if self.bright_limit_mag is not None and self.faint_limit_mag is not None:
                return "IN_RANGE"
        return "UNKNOWN"

    @property
    def magnitude_excluded(self):
        status = self.magnitude_status
        return status in ("SATURATED", "BRIGHTER_THAN_LIMIT") or (
            status == "FAINTER_THAN_LIMIT" and not self.magnitude_limits_are_proxies)


@dataclass(frozen=True)
class SurveyPolicy:
    """Scoring conventions declared by the adapter, independent of evidence delivery."""

    same_time: bool = True
    timing_uncertainty_seconds: float | None = 0.0
    require_comparison: bool = False
    gaia_g_bounds_flux: bool = True
    shared_visit_baseline: bool = False


class Adapter(ABC):
    survey: str
    policy = SurveyPolicy()

    @abstractmethod
    def coverage(self, ra, dec) -> tuple[Window, ...] | None:
        """Coverage windows, empty for checked absence, or None for unknown."""

    @abstractmethod
    def fetch(self, targets) -> pa.Table:
        """Return normalized measurements for a batch of targets.

        A tier returns all available products for each requested source in its
        survey or no rows for an explicit miss. Access or integrity errors raise.
        """

    def event_evidence(self, target, rows, field, rule, verdict):
        """Optional survey evidence and conservative gates on the core verdict."""
        return None


class Registry:
    def __init__(self):
        self._adapters = {}

    def register(self, adapter):
        if not s.text(adapter.survey) or adapter.survey in self._adapters:
            raise ValueError(f"Invalid or duplicate survey: {adapter.survey!r}")
        self._adapters[adapter.survey] = adapter
        return adapter

    def __getitem__(self, survey):
        return self._adapters[survey]

    def __iter__(self):
        return (self._adapters[key] for key in sorted(self._adapters))

    def __len__(self):
        return len(self._adapters)


def fetch_checked(adapter, targets, served_by=None):
    table = s.validate_light_curve(adapter.fetch(targets))
    ids = set(table["source_id"].to_pylist())
    if (ids - {target.source_id for target in targets}
            or set(table["survey"].to_pylist()) - {adapter.survey}
            or (served_by is not None and set(table["served_by"].to_pylist()) - {served_by})):
        raise ValueError("Adapter returned foreign targets, survey or delivery tier")
    return table, ids


class BucketFirst(Adapter):
    """Use lower-priority tiers only for explicit target/survey misses.

    Coverage is an independent inventory, supplied by the primary adapter.
    A bad-quality light curve, incomplete inventory or failed request is not
    permission to substitute another reduction. No lower tier is enabled by default.
    """

    def __init__(self, bucket_copy, *, public_cloud_in_place=None, api_fallback=None):
        self.survey = bucket_copy.survey
        self.policy = bucket_copy.policy
        self.tiers = (bucket_copy, public_cloud_in_place, api_fallback)
        if any(tier is not None and tier.survey != self.survey for tier in self.tiers):
            raise ValueError("Delivery tiers must belong to the same survey")
        if any(tier is not None and tier.policy != self.policy for tier in self.tiers):
            raise ValueError("Delivery tiers must use the same scoring policy")

    def coverage(self, ra, dec):
        return self.tiers[0].coverage(ra, dec)

    def event_evidence(self, target, rows, field, rule, verdict):
        return self.tiers[0].event_evidence(target, rows, field, rule, verdict)

    def fetch(self, targets):
        pending = list(targets)
        tables = []
        for tier, name in zip(self.tiers, s.SERVICE_ORDER, strict=True):
            if tier is not None and pending:
                table, found = fetch_checked(tier, pending, name)
                tables.append(table)
                pending = [target for target in pending if target.source_id not in found]
        return pa.concat_tables(tables) if tables else s.light_curve(())


class FakeAdapter(Adapter):
    """Synthetic fixture with no I/O."""

    def __init__(self, survey, windows, table, *, policy=None):
        self.survey = survey
        if policy is not None:
            self.policy = policy
        self.windows = dict(windows)
        self.table = s.validate_light_curve(table)

    def coverage(self, ra, dec):
        return self.windows.get((ra, dec))

    def fetch(self, targets):
        wanted = pa.array(sorted({target.source_id for target in targets}), type=s.I)
        return self.table.filter(pc.is_in(self.table["source_id"], value_set=wanted))
