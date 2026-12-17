"""NEOWISE-R final L1b source detections via anonymous order-5 Parquet."""

from collections import defaultdict

from astropy import units as u
from astropy.time import Time

from .. import schema as s
from .base import SurveyPolicy
from .bulk import LocalMatches, WISE_HOST, cells, healpix, julian_year, object_id, public_url, routing_caps, sky_cells
from .measure import AMBIGUOUS, ARTIFACT, BAD_FRAME, BAD_VALUE, SATURATED, BulkSurvey, Sample, native_json, number

ROOT = "wise/neowiser/catalogs/p1bs_psd/healpix_k5"
YEARS = tuple(f"year{n}" for n in range(1, 12)) + ("addendum",)
START_MJD = Time("2013-12-13", scale="utc").mjd
END_MJD = Time("2024-08-02", scale="utc").mjd
SATURATION_OUTAGE_MJD = tuple(Time(
    ["2024-07-13T21:51:41", "2024-07-24T03:24:12"], scale="utc").mjd)
EPOCHS = tuple(julian_year(mjd, 2400000.5) for mjd in (START_MJD, END_MJD))
COLUMNS = ("ra", "dec", "mjd", "source_id", "scan_id", "frame_num", "cc_flags", "ph_qual",
           "qual_frame", "qi_fact", "saa_sep", "moon_masked", "nb",
           *(f"w{i}{name}" for i in (1, 2) for name in ("mpro", "sigmpro", "sat", "snr", "rchi2")))

PILOT_COLUMNS = ("allwise_cntr", "r_allwise", "n_allwise")


def pilot_prefix(pixel, year="year8"):
    return (f"{ROOT}/{year}/neowiser-healpix_k5-{year}.parquet/"
            f"healpix_k0={pixel >> 10}/healpix_k5={pixel}/")


class Neowise(BulkSurvey):
    survey, release = "wise", "neowiser-final"
    native_time_system, pixel_scale = "MJD(UTC), frameset timestamp", 2.75
    radii = {"W1": 6.32, "W2": 7.15}  # IRSA 80% encircled-light radius, not diameter.
    radius_match_arcsec = 2.0
    # The 2-second allowance is a working convention, not a hard calibration bound.
    policy = SurveyPolicy(timing_uncertainty_seconds=2.0, require_comparison=True,
                          gaia_g_bounds_flux=False, shared_visit_baseline=True)
    visit_gap_days = 2.0
    photometry_id = "local-positional-series"
    timing_note = "Documented midpoint correction, geocentric proxy for low-Earth spacecraft"
    pilot_cells = {"sparse": 1986, "typical": 11831, "crowded": 7207}

    def __init__(self, public, *, w2_remainders=None):
        self.public = public
        self.w2_remainders = {} if w2_remainders is None else dict(w2_remainders)
        if not all(s.text(scan) and s.finite(value) for scan, value in self.w2_remainders.items()):
            raise ValueError("Invalid NEOWISE-R scan zero-point remainder")

    @classmethod
    def from_request(cls, public, request, *, work_dir):
        table = request.get("w2_calibration")
        if table is None:
            return cls(public)
        if (not isinstance(table, dict)
                or table.get("source") != "NEOWISE-R Explanatory Supplement IV.2.d.ii Table 2"
                or not isinstance(table.get("observed_minus_expected_mag_by_scan"), dict)):
            raise ValueError("W2 remainders require the staged official correction")
        return cls(public, w2_remainders=table["observed_minus_expected_mag_by_scan"])

    def batches(self, pixels, years=YEARS, *, pilot=False):
        columns = (*COLUMNS, *PILOT_COLUMNS) if pilot else COLUMNS
        for pixel in sorted(pixels):
            for year in years:
                prefix = pilot_prefix(pixel, year)
                for key, etag in self.public.s3_keys(WISE_HOST, prefix):
                    if key.endswith(".parquet"):
                        url = public_url(WISE_HOST, key)
                        for batch in self.public.parquet(url, columns, etag=etag):
                            yield f"k5-{pixel}", url, batch

    @staticmethod
    def limits(field, band):
        return (8.0, 15.8) if band == "W1" else (7.0, 14.2)

    def samples(self, row, field, part, url, ambiguous=False):
        native_time = row["mjd"]
        if not s.finite(native_time) or not START_MJD <= native_time < END_MJD:
            raise ValueError("Unexpected NEOWISE frameset time")
        for i, band in enumerate(self.radii):
            w = f"w{i+1}"
            mag, err = number(row[f"{w}mpro"]), number(row[f"{w}sigmpro"])
            sat, cc, ph, moon = row[f"{w}sat"], row["cc_flags"], row["ph_qual"], row["moon_masked"]
            flags = AMBIGUOUS if ambiguous else 0
            if not (s.finite(mag) and s.positive(err) and isinstance(ph, str) and ph[i:i+1] in ("A", "B")):
                flags |= BAD_VALUE
            if not (isinstance(cc, str) and cc[i:i+1] == "0" and row["nb"] == 1
                    and isinstance(moon, str) and moon[i:i+1] == "0"):
                flags |= ARTIFACT
            if s.positive(sat) or SATURATION_OUTAGE_MJD[0] <= native_time <= SATURATION_OUTAGE_MJD[1]:
                flags |= SATURATED
            elif not s.finite(sat) or sat < 0:
                flags |= BAD_VALUE
            if not (s.positive(row["qual_frame"]) and s.positive(row["qi_fact"]) and s.positive(row["saa_sep"])):
                flags |= BAD_FRAME
            chi = row[f"{w}rchi2"]
            if not (s.finite(chi) and 0 <= chi < 2):
                flags |= ARTIFACT
            remainder = self.w2_remainders.get(row["scan_id"]) if band == "W2" else None
            native_mag = mag
            if band == "W2":
                if remainder is None:
                    flags |= BAD_FRAME
                else:
                    mag -= remainder
            meta = {k: row[k] for k in ("scan_id", "frame_num", "cc_flags", "ph_qual", "moon_masked", "nb",
                                         "qi_fact", "qual_frame", "saa_sep", f"{w}sat", f"{w}snr", f"{w}rchi2")}
            meta.update(native_profile_mag=native_mag, correction_mag=remainder)
            yield Sample(field, band, "local-positional-series", object_id(row["source_id"]), native_time,
                         mag, err, flags, url, part, native_json(meta))

    def routing_cells(self, routes, positions, fields):
        return sky_cells(5, routing_caps(routes, positions, fields, EPOCHS, self.radius_match_arcsec))

    def eligible_controls(self, candidates, controls, fields):
        touched = self.routing_cells(candidates.values(), candidates, fields)
        return {key: pos for key, pos in controls.items() if cells(5, (pos,), 0.000001) & touched}

    def acquire(self, positions, *, routing_positions=None, fields=None):
        found = defaultdict(list)
        if not positions:
            return found, {}, {}
        fields = {} if fields is None else fields
        matcher = LocalMatches(positions, self.radius_match_arcsec, fields=fields, epochs=EPOCHS)
        hp = healpix(5)
        home = {sid: f"k5-{int(hp.lonlat_to_healpix(ra*u.deg, dec*u.deg))}" for sid, (ra, dec) in positions.items()}
        read_parts = set()
        routes = positions.values() if routing_positions is None else routing_positions
        for part, url, batch in self.batches(self.routing_cells(routes, positions, fields)):
            read_parts.add(part)
            for sid, row, ambiguous in matcher.rows(
                    batch, epoch=lambda r: julian_year(r["mjd"], 2400000.5) if s.finite(r["mjd"]) else None):
                found[sid].extend(self.samples(row, home[sid], part, url, ambiguous))
        return found, {sid: "yes" if found.get(sid) or home[sid] in read_parts else "unknown"
                       for sid in positions}, {}
