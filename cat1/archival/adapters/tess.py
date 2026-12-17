"""MAST TESS high-level photometry, identity, coverage and sensitivity."""

from collections import defaultdict
from dataclasses import dataclass
from io import BytesIO
import math
import re

from astropy.io import fits
from astropy.time import Time
import numpy as np

from .. import blend, match, schema as s

SURVEY, BAND = "TESS", "TESS"
PIXEL = 21.0
BRIGHT_PROXY = 7.5
FAINT_SELECTION = {"tglc": 16.0, "qlp": 13.5, "tess-spoc": 13.5}
PRODUCTS = ("tglc", "qlp", "tess-spoc", "spoc-2min")
PUBLIC = "https://stpubdata.s3.amazonaws.com/"
PREFIX = {p: f"mast/hlsp/{p}/" for p in PRODUCTS[:-1]} | {"spoc-2min": "tess/public/tid/"}
PATTERNS = {
    "tglc": r"hlsp_tglc_tess_ffi_gaiaid-(?P<id>[0-9]+)-s(?P<sector>[0-9]{4})-cam(?P<cam>[1-4])-ccd(?P<ccd>[1-4])_tess_(?P<release>v1)_llc.fits",
    "qlp": r"hlsp_qlp_tess_ffi_s(?P<sector>[0-9]{4})-(?P<id>[0-9]{16})_tess_(?P<release>v0[12])_llc.fits",
    "tess-spoc": r"hlsp_tess-spoc_tess_phot_(?P<id>[0-9]{16})-s(?P<sector>[0-9]{4})_tess_(?P<release>v1)_lc.fits",
    "spoc-2min": r"tess(?P<date>[0-9]{13})-s(?P<sector>[0-9]{4})-(?P<id>[0-9]{16})-(?P<release>[0-9]{4})-[xsab]_lc.fits",
}


def exact_id(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        value = int(value)
    return s.source_id(value)


@dataclass(frozen=True)
class Product:
    product: str
    object_id: int
    sector: int
    release: str
    camera: int | None
    ccd: int | None
    key: str

    @classmethod
    def parse(cls, product, key):
        if not isinstance(product, str) or product not in PREFIX or not isinstance(key, str):
            raise ValueError("Invalid TESS product/key")
        name = key.rsplit("/", 1)[-1]
        found = re.fullmatch(PATTERNS[product].replace(".fits", r"\.fits"), name)
        if found is None:
            raise ValueError("Not a supported TESS light curve filename")
        row = found.groupdict()
        sector, oid = int(row["sector"]), exact_id(row["id"])
        if not sector:
            raise ValueError("Invalid TESS sector")
        camera, ccd = map(lambda k: int(row[k]) if row.get(k) else None, ("cam", "ccd"))
        base = f"s{sector:04d}/"
        if product == "tglc":
            base += f"cam{camera}-ccd{ccd}/"
            # The MAST manifest is authoritative for the opaque directory
            # split. Do not reconstruct it from a Gaia identifier.
            if not re.fullmatch(re.escape(PREFIX[product] + base) + r"(?:[0-9]{4}/){4}" + re.escape(name), key):
                raise ValueError("Invalid TGLC directory in the bulk manifest")
            return cls(product, oid, sector, row["release"], camera, ccd, key)
        else:
            base += "target/" if product == "tess-spoc" else ""
            digits = f"{oid:016d}"
        base += "/".join(digits[i:i + 4] for i in range(0, len(digits), 4))
        if key != f"{PREFIX[product]}{base}/{name}":
            raise ValueError("TESS key is not in the documented product layout")
        return cls(product, oid, sector, row["release"], camera, ccd, key)

    @property
    def url(self):
        return PUBLIC + self.key

    @property
    def current_clock(self):
        # MAST identifies timing-defective original QLP deliveries. Use corrected versions only.
        return not (self.product == "qlp" and
                    ((self.release == "v01" and 74 <= self.sector <= 79) or 99 <= self.sector <= 104))


def reciprocal(rows):
    """Keep only one-to-one documented cross-identifications. Never infer ID equality."""
    forward, reverse = defaultdict(set), defaultdict(set)
    for left, right in rows:
        left, right = exact_id(left), exact_id(right)
        forward[left].add(right)
        reverse[right].add(left)
    return {left: next(iter(right)) for left, right in forward.items()
            if len(right) == 1 and len(reverse[next(iter(right))]) == 1}


def read_crosswalk(dr4_neighbours, tic_dr3, manifest_tics=(), *, ambiguous_dr3=()):
    # TIC v8's Gaia identifier is DR2, not DR3. It needs a separately pinned
    # ESA DR2 -> EDR3 crosswalk, composed upstream before passing tic_dr3 here.
    # A TGLC target list directly connects TIC to DR3 and is another route.
    clean = reciprocal((row["source_id"], row["dr3_source_id"]) for row in dr4_neighbours
                       if row["probable_match"] is True)
    tic_by_dr3 = reciprocal((*tic_dr3, *manifest_tics))
    for dr3 in ambiguous_dr3:
        tic_by_dr3.pop(exact_id(dr3), None)
    return {sid: {"tglc": dr3, **dict.fromkeys(PRODUCTS[1:], tic_by_dr3.get(dr3))}
            for sid, dr3 in clean.items()}


def compose_tic_dr3(dr3_dr2, dr2_tic):
    """Make an offline TIC projection without hiding either route's competitors.

    Keep the raw joined edges for reverse collision checks. Mark any source for
    which one of the composition legs was nonreciprocal, even if an alternative
    did not join or all alternatives led to the same TIC.
    """
    gaia = {(exact_id(dr3), exact_id(dr2)) for dr3, dr2 in dr3_dr2}
    tic = {(exact_id(dr2), exact_id(oid)) for dr2, oid in dr2_tic}
    gaia_unique, tic_unique = reciprocal(gaia), reciprocal(tic)
    alternatives, candidates = defaultdict(set), defaultdict(set)
    for dr2, oid in tic:
        alternatives[dr2].add(oid)
    ambiguous = set()
    for dr3, dr2 in gaia:
        candidates[dr3].update(alternatives[dr2])
        if gaia_unique.get(dr3) != dr2 or (alternatives[dr2] and dr2 not in tic_unique):
            ambiguous.add(dr3)
    return [dict(dr3_source_id=dr3, tic_id=oid, ambiguous=dr3 in ambiguous)
            for dr3 in sorted(candidates) for oid in (sorted(candidates[dr3]) or [None])]


def identity_status(links):
    if links is None:
        return "unresolved_dr4_dr3"
    return "mapped_dr3_and_tic" if links["qlp"] is not None else "mapped_dr3_only_tic_unresolved"


def clock(native):
    """BTJD midpoint to split BJD(TDB) and Gaia reduced BJD(TCB)."""
    t = Time(2457000.0, native, format="jd", scale="tdb")
    return t.jd1, t.jd2, s.gaia_time(native, "BJD(TDB)", 2457000.0)


def header_value(hdus, name, default=None):
    for hdu in (hdus[1], hdus[0]):
        value = hdu.header.get(name)
        if value is not None:
            return value
    return default


def _radius(hdus, product, names):
    if product == "tglc":
        # Circumscribed screening circles for the corrected extractions.
        return (11.0 * math.sqrt(2) * PIXEL / 2 if "PSF" in names
                else 3.0 * math.sqrt(2) * PIXEL / 2), "circumscribed_model_grid"
    if product == "qlp":
        value = header_value(hdus, "BESTAP")
        if isinstance(value, str):
            token = value.split(":")[0]
            if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", token) and s.positive(float(token)):
                return float(token) * PIXEL, "BESTAP"
    elif "APERTURE" in hdus:
        pixels = np.asarray(hdus["APERTURE"].data)
        if pixels.ndim != 2 or pixels.dtype.kind not in "iu":
            raise ValueError("Invalid SPOC aperture mask")
        yy, xx = np.where((pixels & 2) != 0)
        if len(yy):
            # Conservative bound from any point inside the mask, including pixel edges.
            return float(np.hypot(np.ptp(xx) + 1, np.ptp(yy) + 1)) * PIXEL, "mask_bounding_diagonal"
    return None, "unknown"


def _flags(data, name):
    values = data[name]
    if values.dtype.kind not in "iu" or np.any(values < 0) or np.any(values > 0xffffffff):
        raise ValueError("Invalid native TESS flags")
    return values.astype(np.uint64)


def normalize(raw, product, source_id, provenance):
    """Return exact core rows, aligned time sidecar and per-series FITS diagnostics."""
    s.source_id(source_id)
    s.provenance(provenance)
    with fits.open(BytesIO(raw), memmap=False) as hdus:
        h = lambda k, default=None: header_value(hdus, k, default)
        data = hdus[1].data
        columns = {n.upper(): n for n in data.names}
        get = lambda name: np.asarray(data[columns[name]], dtype=np.float64)
        if (exact_id(h("GAIADR3" if product.product == "tglc" else "TICID")) != product.object_id
                or exact_id(h("SECTOR")) != product.sector):
            raise ValueError("FITS header and manifest disagree on TESS source or sector")
        camera, ccd = exact_id(h("CAMERA")), exact_id(h("CCD"))
        if not (1 <= camera <= 4 and 1 <= ccd <= 4) or (product.camera and (camera, ccd) != (product.camera, product.ccd)):
            raise ValueError("FITS header and manifest disagree on TESS camera/CCD")
        telescope = h("TELESCOP", "TESS")
        if (not isinstance(telescope, str) or telescope.strip() != "TESS" or h("TIMESYS") != "TDB"
                or h("TIMEREF") != "SOLARSYSTEM" or h("TIMEUNIT") != "d"
                or h("BJDREFI") != 2457000 or h("BJDREFF", h("BJDREFR", 0.0)) != 0.0
                or h("BJDREFR", 0.0) != 0.0 or h("TIMEZERO", 0.0) != 0.0
                or h("TIMEPIXR", 0.5) != 0.5):
            raise ValueError("Unrecognised TESS barycentric midpoint convention")
        native = get("TIME")
        timed = np.isfinite(native)
        if np.any(np.abs(native[timed]) > 20000):
            raise ValueError("TESS TIME is not in BTJD days")
        jd1, jd2, gaia = clock(native[timed])
        bounds = h("TSTART"), h("TSTOP")
        if all(x is not None for x in bounds):
            if not (all(s.finite(x) for x in bounds) and bounds[0] <= bounds[1]
                    and max(map(abs, bounds)) <= 20000):
                raise ValueError("Invalid TESS TSTART/TSTOP envelope")
            window_start, window_end = map(float, clock(np.array(bounds))[2])
            if len(gaia):
                window_start, window_end = min(window_start, float(gaia.min())), max(window_end, float(gaia.max()))
            window_basis = "FITS_TSTART_TSTOP_envelope"
        else:
            window_start, window_end = (float(gaia.min()), float(gaia.max())) if len(gaia) else (None, None)
            window_basis = "cadence_envelope" if len(gaia) else "unknown"
        prefix = product.product
        if prefix == "tglc":
            flags = _flags(data, columns["TESS_FLAGS"]) | (_flags(data, columns["TGLC_FLAGS"]) << 32)
            recipes = [("PSF_FLUX", "PSF_ERR", "electron/s"), ("APERTURE_FLUX", "APER_ERR", "electron/s")]
        elif prefix == "qlp":
            flags = _flags(data, columns["QUALITY"])
            names = [("DET_FLUX", "DET_FLUX_ERR"), ("KSPSAP_FLUX", "KSPSAP_FLUX_ERR")]
            recipes = [(a, b, "relative_flux") for a, b in names if a in columns and b in columns]
            if "SAP_FLUX" in columns:
                # Do not reuse the detrended error as a raw error.
                recipes.append(("SAP_FLUX", "SAP_FLUX_ERR", "relative_flux"))
            if not recipes:
                raise ValueError("Unverified QLP flux schema")
        else:
            flags = _flags(data, columns["QUALITY"])
            recipes = [("SAP_FLUX", "SAP_FLUX_ERR", "electron/s"),
                       ("PDCSAP_FLUX", "PDCSAP_FLUX_ERR", "electron/s")]
        timed_flags = flags[timed]
        span = h("TIMEDEL")
        # DATA_REL and SCID identify sector deliveries, not the mission-wide
        # 120-second reduction family. Record them separately in evidence.
        release = prefix if prefix == "spoc-2min" else f"{prefix}-{product.release}"
        field = f"s{product.sector:04d}-cam{camera}-ccd{ccd}"
        # Use the product-specific release + actual pipeline and camera in evidence.
        info, rows, times = [], [], []
        for fluxcol, errcol, unit in recipes:
            flux = get(fluxcol)[timed]
            error_header = h(errcol) if prefix == "tglc" else None
            err = (get(errcol)[timed] if errcol in columns else
                   np.full(len(flux), float(error_header) if s.finite(error_header) else np.nan))
            if len(err) != len(flux) or err.ndim != 1 or flux.ndim != 1:
                raise ValueError("Non-scalar TESS cadence")
            radius, radius_basis = _radius(hdus, prefix, fluxcol)
            crowd, flfrc = h("CROWDSAP"), h("FLFRCSAP")
            if crowd is not None and not (s.finite(crowd) and 0 <= crowd <= 1):
                raise ValueError("Invalid TESS CROWDSAP")
            if flfrc is not None and not (s.finite(flfrc) and 0 <= flfrc <= 1):
                raise ValueError("Invalid TESS FLFRCSAP")
            sat = h("SATURATE")
            if sat is not None and not s.finite(sat):
                raise ValueError("Invalid TESS SATURATE")
            # A detector saturation level is not a per-target saturation decision.
            magnitude = h("TESSMAG")
            common = dict(source_id=source_id, survey=SURVEY, data_release=release, field_id=field,
                          instrument_band=BAND, time_scale="BJD(TDB)", time_offset_jd=2457000.0,
                          photometry_id=fluxcol, mag=None, flux_unit=unit, pixel_scale_arcsec=PIXEL,
                          aperture_radius_arcsec=radius, **provenance)
            series_rows = []
            for t, f, e, flag, a, b, g in zip(native[timed], flux, err, timed_flags, jd1, jd2, gaia, strict=True):
                accepted = flag == 0 and np.isfinite(f) and s.positive(e) and product.current_clock
                accepted = accepted and (crowd is None or crowd > 0)
                if prefix == "qlp":
                    # Preserve detrended series as diagnostics, not as dip evidence.
                    accepted = accepted and fluxcol == "SAP_FLUX"
                if prefix == "spoc-2min":
                    accepted = accepted and s.positive(span) and abs(span * 86400 - 120) < 1
                series_rows.append(dict(common, time=float(t), flux=float(f) if s.finite(f) else None,
                                        error=float(e) if s.finite(e) else None,
                                        flags=int(flag), quality_mask=bool(accepted)))
                times.append(dict(source_id=source_id, data_release=release, field_id=field, photometry_id=fluxcol,
                                  object_id=str(product.object_id), native_time=float(t), bjd_tdb_jd1=float(a),
                                  bjd_tdb_jd2=float(b), time_gaia=float(g)))
            rows.extend(series_rows)
            info.append(dict(product=prefix, object_id=str(product.object_id), sector=product.sector,
                             data_release=release, field_id=field, photometry_id=fluxcol,
                             tess_mag=float(magnitude) if s.finite(magnitude) else None,
                             cadence_days=float(span) if s.positive(span) else None,
                             clock_approved=product.current_clock, n_untimed=int((~timed).sum()),
                             aperture_radius_arcsec=radius, aperture_radius_basis=radius_basis,
                             flux_error_basis=errcol if errcol in columns or s.positive(error_header) else None,
                             crowdsap=crowd, contamination_fraction=None if crowd is None else 1 - crowd,
                             flfrcsap=flfrc, native_saturation_header=sat, pipeline=h("PROCVER"),
                             file_version=h("FILEVER"), mission_data_release=h("DATA_REL"),
                             mission_scid=product.release if prefix == "spoc-2min" else None,
                             fits_checksums=[hdu.header.get("CHECKSUM") for hdu in hdus],
                             start_gaia=window_start, end_gaia=window_end, window_basis=window_basis))
    return s.light_curve(rows), times, info


def fractional_scatter(flux):
    flux = np.asarray(flux, dtype=float)
    median = np.median(flux) if len(flux) >= 3 else None
    if s.positive(median):
        return float(1.4826 * np.median(np.abs(flux / median - 1)))
    return None


def disposition(footprint):
    return {"yes": match.INSUFFICIENT_SENSITIVITY, "no": match.NO_COVERAGE, "unknown": match.UNKNOWN}[footprint]


def coverage_row(source_id, info, comparison_scatter):
    """Encode TESS eligibility and reduction evidence in a generic window."""
    return dict(source_id=source_id, data_release=info["data_release"], field_id=info["field_id"],
                instrument_band=BAND, photometry_id=info["photometry_id"],
                start_gaia=info["start_gaia"], end_gaia=info["end_gaia"],
                bright_limit_mag=BRIGHT_PROXY, faint_limit_mag=FAINT_SELECTION.get(info["product"]),
                target_mag=info["tess_mag"],
                comparison_scatter_fraction=comparison_scatter if s.positive(comparison_scatter) else None,
                partial_inventory=True, contemporaneous=1 <= info["sector"] <= 20,
                flux_deblended=info["product"] == "tglc" or info["photometry_id"] == "PDCSAP_FLUX",
                requires_empirical_noise=True, magnitude_limits_are_proxies=True, crowdsap=info.get("crowdsap"))


def evidence(target, points, info, field, comparison, *, gaia_g=None):
    """Report one reduction's diagnostics before any inference. No null by default."""
    time, flux, _ = match.measurements(points)
    mag, product, radius = info["tess_mag"], info["product"], info["aperture_radius_arcsec"]
    limit = FAINT_SELECTION.get(product)
    faint = ("unknown" if mag is None or limit is None else
             "at_or_beyond_nominal_selection" if mag >= limit else "below_nominal_selection")
    # 1 day exclusion is an evidence diagnostic, not a match tolerance. Widen
    # it for a longer measured event so its wings do not define its own baseline.
    marks, duration = target.marked_times_gaia, target.duration_days
    baseline = np.ones(len(time), dtype=bool)
    counts = []
    for mark in marks:
        delta = np.abs(time - mark)
        counts.append(dict(mark_gaia=mark, n_good_within_1d=int((delta <= 1).sum())))
        baseline &= delta > max(1.0, (duration or 0) / 2)
    scatter = fractional_scatter(flux[baseline])
    qualified = [c["scatter"] for c in comparison
                 if c["nonvariable"] is True and mag is not None and c["tess_mag"] is not None
                 and abs(c["tess_mag"] - mag) <= 0.5 and s.positive(c["scatter"])]
    ctrl = float(np.median(qualified)) if qualified else None
    epochs = list(marks) + ([] if not len(time) else [float(np.median(time))])
    checks = [
        dict(epoch_gaia=t, **blend.screen(field, time_gaia=t, sign=target.sign, depth=None,
                                         aperture_radius_arcsec=radius, pixel_scale_arcsec=PIXEL))
        for t in epochs
    ]
    saturation = ("unknown" if mag is None else "bright_saturation_risk_proxy" if mag <= BRIGHT_PROXY
                  else "not_bright_by_magnitude_proxy")
    return dict(info, inside_footprint="yes", n_good=len(time), n_out_of_event=int(baseline.sum()),
                good_start_gaia=float(time[0]) if len(time) else None,
                good_end_gaia=float(time[-1]) if len(time) else None,
                good_span_days=float(time[-1] - time[0]) if len(time) else None,
                within_1d=counts, gaia_g=gaia_g,
                gaia_g_note=("faint Gaia G range; evaluate TESS magnitude and measured scatter"
                             if s.finite(gaia_g) and gaia_g >= 16 else None),
                nominal_t_mag_limit=limit, faint_limit_flag=faint, saturation_flag=saturation,
                target_fractional_scatter=scatter, comparison_median_fractional_scatter=ctrl,
                n_nonvariable_comparisons=len(qualified), gaia_blend=checks,
                disposition=disposition("yes"))
