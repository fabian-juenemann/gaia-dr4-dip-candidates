"""Offline survey clocks. Only the WISE approximate clock can feed same-time trials."""

from astropy import units as u
from astropy.coordinates import EarthLocation, SkyCoord
from astropy.time import Time, TimeDelta
import numpy as np

from .. import schema as s

GEOCENTER = EarthLocation.from_geocentric(0, 0, 0, unit=u.m)
HALEAKALA = EarthLocation.from_geodetic(-156.2559, 20.7073, 3050)
LAS_CAMPANAS = EarthLocation.from_geodetic(-70.7016, -29.0099, 2301)
WISE_CHANGE = 57196.47882488


def topocentric_bjd(time, direction):
    return s.coordinate_bjd_tdb(time.jd2, f"JD({time.scale.upper()})", time.jd1,
                                target=direction, location=time.location)


def convert(clock, values, ra, dec):
    direction = SkyCoord(ra * u.deg, dec * u.deg)
    if clock == "wise":
        native = Time(values, format="mjd", scale="utc", location=GEOCENTER)
        midpoint = native - TimeDelta(np.where(np.asarray(values) < WISE_CHANGE, 1.57, 0.57), format="sec")
        bjd = topocentric_bjd(midpoint, direction)
    elif clock == "ps1":
        bjd = s.coordinate_bjd_tdb(values, "MJD(TAI)", 0., target=direction, location=HALEAKALA)
    elif clock == "ogle":
        # Provisional scale for recurrence only. The policy blocks Gaia-time trials.
        bjd = s.coordinate_bjd_tdb(values, "HJD(UTC)", 2450000., target=direction, location=LAS_CAMPANAS)
    else:
        raise ValueError("Unknown survey clock")
    return bjd.jd1, bjd.jd2, s.gaia_time(bjd.jd2, "BJD(TDB)", bjd.jd1)
