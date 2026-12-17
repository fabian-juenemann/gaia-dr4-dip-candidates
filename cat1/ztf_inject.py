"""Carry an injected Gaia dip into a control star's real ZTF DR24 epochs, offline.

Only the measurement kit uses this (job ztfinj1, owner go research/owner_answer_20261210_ztf_injection_go.txt).
Injected data are known-truth control material and never enter a catalogue table, release package or bucket
product (guard: tests/test_ztf_inject.py::test_guard_injected_ztf_reaches_only_the_kit_panel).

Input epochs are the rows of the repo's ZTF DR24 reader, ``cat1.archival.adapters.ztf.normalize``. Their
``time_gaia`` column is already BJD(TCB) minus 2455197.5: the reader converts HMJD(UTC) at Palomar to
BJD(TDB) (``ztf.bjd_from_hmjd``) and then to the Gaia scale with ``cat1.archival.schema.gaia_time``. The
Gaia dip comes as a ``cat1.e2e_inject.InjectionSpec`` (centre and window in the same scale), and the profile is
the same function the Gaia injection uses (``e2e_inject._band_profiles``), so shape and timing are identical.

Colour rule (rule 28, one rule for every item): GREY, depth_g = depth_r = depth_G.
  Source: none found for a per-band ZTF depth of an injected Gaia dip (searched 2026-12-10 in docs/PREREGISTRATION.md,
  docs/CALIBRATION_PLAN.md, docs/LITERATURE_TRUTH.md and cat1/calibration; no external search, this job has no
  external requests). Chosen by us, no source found, after seeing DR4 data. It matches the preregistered KA survey
  injection, docs/CALIBRATION_PLAN.md:63: "For recovery inject the same depth and time window into staged survey
  photometry", and cat1/calibration/cases.py survey_photometry. Limitation: real dippers are often redder in depth
  (extinction-like); a grey dip is the shallowest-in-g end of docs/PREREGISTRATION.md:680-681 ("the envelope spanning
  grey and extinction-like depths"), so injected ZTF dips can look slightly less chromatic than some real ones.

Only the flux scale changes: mag' = mag - 2.5 log10(1 - depth * profile). The star's real epochs, times, errors
(a magnitude error is unchanged by a flux scale), flags and noise stay; epochs with zero profile are untouched.
Rule 28, known limit (review r668 L2): magnitude errors are not rescaled inside an injected dip; a real dip on a
photon-noise-limited star would raise them by about 1/sqrt(scale), a flux-scale injection does not.
A changed magnitude is rounded to float32 like every native DR24 magnitude, so the value pattern does not differ.
The injection draws no random numbers; the spec seed is recorded with the result for the audit trail.
"""

import math

import numpy as np
import pyarrow as pa

from .e2e_inject import InjectionSpec, _band_profiles

RULE = "grey"
RULE_SOURCE = ("chosen by us, no source found (2026-12-10); matches docs/CALIBRATION_PLAN.md:63 KA "
               "'inject the same depth and time window into staged survey photometry'")
BANDS = ("g", "r")
REQUIRED = ("instrument_band", "time_gaia", "mag", "error")


def band_depths(spec):
    """Per-band ZTF peak depth under the one written colour rule."""
    return {band: spec.depth for band in BANDS}


def inject_ztf(epochs, spec):
    """Return (table, record): ``epochs`` with the Gaia dip of ``spec`` applied to g and r magnitudes.

    ``epochs`` is a pyarrow Table from ``ztf.normalize`` (or a concatenation for one star). The schema and row
    order are preserved and the input is never mutated. Epochs without a finite magnitude cannot be dimmed and
    stay as they are; i-band epochs stay as they are (the kit panel shows g and r only).
    """
    if not isinstance(spec, InjectionSpec):
        raise ValueError("spec must be an InjectionSpec")
    if not isinstance(epochs, pa.Table) or any(name not in epochs.schema.names for name in REQUIRED):
        raise ValueError(f"epochs must be a ZTF reader table with {', '.join(REQUIRED)}")
    times = np.asarray(epochs["time_gaia"].to_numpy(zero_copy_only=False), dtype=np.float64)
    if not np.isfinite(times).all():
        raise ValueError("ZTF epochs need finite time_gaia (BJD(TCB) - 2455197.5)")
    profile = _band_profiles(times, spec)
    bands = epochs["instrument_band"].to_pylist()
    mags = epochs["mag"].to_pylist()
    depths = band_depths(spec)
    has_flux = "flux" in epochs.schema.names
    fluxes = epochs["flux"].to_pylist() if has_flux else None
    changed = {band: 0 for band in BANDS}
    for i, (band, mag) in enumerate(zip(bands, mags, strict=True)):
        if band not in depths or profile[i] == 0:
            continue
        scale = 1.0 - depths[band] * float(profile[i])
        touched = False
        if mag is not None and math.isfinite(mag):
            mags[i] = float(np.float32(mag - 2.5 * math.log10(scale)))
            touched = True
        if has_flux and fluxes[i] is not None and math.isfinite(fluxes[i]) and fluxes[i] > 0:
            fluxes[i] = fluxes[i] * scale
            touched = True
        changed[band] += touched
    out = epochs.set_column(epochs.schema.get_field_index("mag"), epochs.schema.field("mag"),
                            pa.array(mags, type=epochs.schema.field("mag").type))
    if has_flux:
        out = out.set_column(out.schema.get_field_index("flux"), out.schema.field("flux"),
                             pa.array(fluxes, type=out.schema.field("flux").type))
    record = dict(rule=RULE, rule_source=RULE_SOURCE, depth_by_band=depths, seed=spec.seed,
                  t_center=spec.t_center, duration_days=spec.duration_days, shape=spec.shape,
                  time_scale="BJD(TCB) - 2455197.5", n_changed=changed)
    return out, record
