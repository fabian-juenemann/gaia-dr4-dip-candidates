"""Pan-STARRS1 DR2 Detection HATS. Historical recurrence and period only."""

from collections import defaultdict
from dataclasses import replace
import csv
import io
import math

from astropy import units as u
import pyarrow.compute as pc

from .. import schema as s
from . import bulk
from .base import SurveyPolicy
from .bulk import LocalMatches, PS1_HOST, healpix, julian_year, object_id, public_url, routing_caps, sky_cells
from .measure import AMBIGUOUS, ARTIFACT, BAD_VALUE, SATURATED, BulkSurvey, Sample, native_json

ROOT = "panstarrs/ps1/public/hats/detection/detection"
COLUMNS = ("ra", "dec", "objID", "uniquePspsP2id", "filterID", "obsTime", "psfFlux", "psfFluxErr",
           "psfQfPerfect", "infoFlag", "infoFlag2", "infoFlag3")
# MAST DetectionFlags (infoFlag) and DetectionFlags2 (infoFlag2).
SATURATION = 0x80 | 0x1000  # SATSTAR, SATURATED
IMAGE_ARTIFACT = (0x8 | 0x10 | 0x100 | 0x400 | 0x800 | 0x2000 |
                  0x20000000 | 0x40000000 | 0x80000000)  # PEAK_ON_SPIKE/GHOST/OFF_CHIP
ON_SPIKE = 0x8  # DetectionFlags2, not DetectionFlags
MJD_BOUNDS = (54000, 58000)  # Existing native-input sanity bounds.
EPOCHS = tuple(julian_year(mjd, 2400000.5) for mjd in MJD_BOUNDS)
BRIGHT_LIMIT_MAG = dict(zip("grizy", (14.5, 15.0, 15.0, 14.0, 13.0), strict=True))


def valid_epoch(native):
    return s.finite(native) and MJD_BOUNDS[0] < native < MJD_BOUNDS[1]


def parse_partitions(data):
    reader = csv.DictReader(io.StringIO(data.decode("ascii")))
    if reader.fieldnames != ["Norder", "Npix"]:
        raise ValueError("Unexpected PS1 HATS partition schema")
    partitions = set()
    for row in reader:
        order, pixel = int(row["Norder"]), int(row["Npix"])
        if not (0 <= order <= 29 and 0 <= pixel < 12 * 4**order) or (order, pixel) in partitions:
            raise ValueError("Invalid or duplicate PS1 HATS leaf")
        partitions.add((order, pixel))
    if not partitions or any((parent, pixel >> (2 * (order-parent))) in partitions
                             for order, pixel in partitions for parent in range(order)):
        raise ValueError("Empty or overlapping PS1 HATS partition index")
    return partitions


def path(order, pixel):
    return f"{ROOT}/dataset/Norder={order}/Dir={(pixel//10000)*10000}/Npix={pixel}.parquet"


class PanStarrs1(BulkSurvey):
    survey, release = "ps1", "dr2"
    native_time_system, pixel_scale = "MJD(TAI), observation midpoint", 0.258
    radii = dict.fromkeys("grizy", 1.5)
    radius_match_arcsec = 1.0
    policy = SurveyPolicy(same_time=False, timing_uncertainty_seconds=None, require_comparison=True,
                          shared_visit_baseline=True)
    visit_gap_days = 14.0
    photometry_id = "psf"
    timing_note = "Haleakala topocentric conversion. No contemporaneous trial under any rule."
    # Fixed public reference regions. The pilot resolves their actual adaptive leaves.
    pilot_positions = {"sparse": (180.0, 45.0), "typical": (135.0, 15.0), "crowded": (285.0, 5.0)}

    def __init__(self, public):
        self.public = public
        self._partitions = None
        self._max_order = None

    def partitions(self):
        if self._partitions is None:
            data, _ = self.public.read(public_url(PS1_HOST, ROOT + "/partition_info.csv"))
            self._partitions = parse_partitions(data)
            self._max_order = max(order for order, _ in self._partitions)
        return self._partitions

    @staticmethod
    def limits(field, band):
        return BRIGHT_LIMIT_MAG[band], dict(
            zip("grizy", (22.2, 22.0, 21.5, 20.8, 19.8)))[band]

    def batches(self, leaves):
        for order, pixel in sorted(leaves):
            url = public_url(PS1_HOST, path(order, pixel))
            for batch in self.public.parquet(url, COLUMNS):
                yield f"k{order}-{pixel}", url, batch

    def leaves(self, routes, positions=None, fields=None):
        positions = {} if positions is None else positions
        fields = {} if fields is None else fields
        parts = self.partitions()
        order = self._max_order
        return {(o, pix >> (2 * (order - o))) for pix in sky_cells(order, routing_caps(routes, positions, fields, EPOCHS, self.radius_match_arcsec))
                for o in range(order + 1)} & parts

    def home(self, position):
        ra, dec = position
        parts = self.partitions()
        order = self._max_order
        pix = int(healpix(order).lonlat_to_healpix(ra*u.deg, dec*u.deg))
        for o in range(order, -1, -1):
            leaf = o, pix >> (2 * (order - o))
            if leaf in parts:
                return leaf
        return None

    def eligible_controls(self, candidates, controls, fields):
        touched = self.leaves(candidates.values(), candidates, fields) if candidates else set()
        return {key: pos for key, pos in controls.items() if touched and self.home(pos) in touched}

    def samples(self, row, field, part, url, ambiguous=False):
        row = {key: None if value == -999 else value for key, value in row.items()}
        native = row["obsTime"]
        if native is None:
            return
        if not valid_epoch(native) or row["filterID"] is not None and row["filterID"] not in (1, 2, 3, 4, 5):
            raise ValueError("Unexpected PS1 filter or epoch in the DR2 source product")
        if row["filterID"] is None:
            return
        obj, detection = row["objID"], row["uniquePspsP2id"]
        if obj is None or detection is None:
            return  # No native identity is available for a reproducible extraction.
        flux, err = row["psfFlux"], row["psfFluxErr"]
        band = "grizy"[row["filterID"] - 1]
        mag = -2.5 * math.log10(flux / 3631) if s.positive(flux) else math.nan
        error = 2.5 / math.log(10) * err / flux if s.positive(err) and s.positive(flux) else math.nan
        flags = AMBIGUOUS if ambiguous or obj <= 0 else 0
        if not (s.finite(mag) and s.positive(error) and s.finite(row["psfQfPerfect"])
                and 0.95 <= row["psfQfPerfect"] <= 1):
            flags |= BAD_VALUE
        info = row["infoFlag"]
        info2 = row["infoFlag2"]
        if (not isinstance(info, int) or info & IMAGE_ARTIFACT
                or isinstance(info2, int) and info2 & ON_SPIKE):
            flags |= ARTIFACT
        if (isinstance(info, int) and info & SATURATION) or (s.finite(mag) and mag <= BRIGHT_LIMIT_MAG[band]):
            flags |= SATURATED
        meta = {k: row[k] for k in ("infoFlag", "infoFlag2", "infoFlag3", "psfQfPerfect", "psfFlux", "psfFluxErr")}
        yield Sample(field, band, object_id(obj), object_id(detection),
                     native, mag, error, flags, url, part, native_json(meta))

    def acquire(self, positions, *, routing_positions=None, fields=None):
        found = defaultdict(list)
        if not positions:
            return found, {}, {}
        fields = {} if fields is None else fields
        matcher = LocalMatches(positions, self.radius_match_arcsec, fields=fields, epochs=EPOCHS, resolved=True)
        homes = {sid: self.home(pos) for sid, pos in positions.items()}
        routes = positions.values() if routing_positions is None else routing_positions

        def epoch(row):
            # Corrupt epochs still reach samples() on a static match.
            native = row["obsTime"]
            return julian_year(native, 2400000.5) if valid_epoch(native) else None

        for part, url, batch in self.batches(self.leaves(routes, positions, fields)):
            native = batch["obsTime"]
            valid = pc.and_(pc.is_valid(native), pc.not_equal(native, -999))
            for sid, row, ambiguous in matcher.rows(batch.filter(valid), epoch=epoch):
                home = homes[sid]
                # The leaf routes I/O, not photometry. A PS1 object can span leaves.
                field = f"k{home[0]}-{home[1]}" if home is not None else part
                found[sid].extend(self.samples(row, field, part, url, ambiguous))
        for sid, rows in found.items():
            if len({row.object_id for row in rows if not row.flags}) > 1:
                found[sid] = [replace(row, flags=row.flags | AMBIGUOUS) for row in rows]
        return found, {sid: "yes" if found.get(sid) or home is not None else "no" for sid, home in homes.items()}, {}
