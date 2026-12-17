"""Screen GaiaSource neighbours using a top-hat survey footprint and Gaia G flux."""

from dataclasses import dataclass
import math
import sys

import numpy as np

from . import schema as s

MAS_TO_RAD = math.pi / (180 * 3600 * 1000)


@dataclass(frozen=True)
class Field:
    target: dict
    neighbours: tuple[dict, ...]
    radius_arcsec: float


def direction(row, epoch):
    if not s.position(row["ra"], row["dec"]) or not s.finite(row["ref_epoch"]):
        return None, False
    lon, lat = np.deg2rad([row["ra"], row["dec"]])
    sl, cl, sb, cb = np.sin(lon), np.cos(lon), np.sin(lat), np.cos(lat)
    xyz = np.array([cb * cl, cb * sl, sb])
    east, north = np.array([-sl, cl, 0]), np.array([-sb * cl, -sb * sl, cb])
    pmra, pmdec = row.get("pmra"), row.get("pmdec")
    moved = s.finite(pmra) and s.finite(pmdec)
    if moved:
        xyz += (epoch - row["ref_epoch"]) * MAS_TO_RAD * (pmra * east + pmdec * north)
    return xyz / np.linalg.norm(xyz), moved


def separation(a, b):
    return math.degrees(math.atan2(np.linalg.norm(np.cross(a, b)), a @ b)) * 3600


def motion_bound(row, epoch, half_years):
    if s.finite(row.get("pmra")) and s.finite(row.get("pmdec")):
        # The angular speed of the normalized linear tangent-plane motion
        # never exceeds the catalogue proper-motion amplitude.
        return math.hypot(row["pmra"], row["pmdec"]) * half_years / 1000
    return 0.0 if epoch == row["ref_epoch"] and half_years == 0 else None


def screen(field, *, time_gaia, sign, depth, aperture_radius_arcsec, pixel_scale_arcsec, half_span_days=0,
           gaia_g_bounds_flux=True):
    """Return dilution (target share) and whether a single neighbour can explain the signal.

    With only a pixel scale the one-pixel estimate can flag a blend, not clear
    one. A missing cone, insufficient radius or unknown G photometry cannot
    establish that a signal is isolated.
    """
    radius = aperture_radius_arcsec if aperture_radius_arcsec is not None else pixel_scale_arcsec
    method = ("aperture" if aperture_radius_arcsec is not None
              else "one_pixel_proxy" if radius is not None else None)
    out = dict(radius_arcsec=radius, footprint=method, field_radius_arcsec=None,
               neighbour_count=None, neighbour_ids=None, static_positions=None,
               target_flux_fraction=None, max_neighbour_flux_fraction=None, max_neighbour_fraction_lower_bound=None,
               max_neighbour_to_target_flux_ratio_lower_bound=None,
               neighbour_can_explain=None, complete=False, reason=None)
    if field is None or not s.positive(radius):
        out["reason"] = "missing GaiaSource cone or survey footprint"
        return out
    out["field_radius_arcsec"] = field.radius_arcsec
    epoch = 2000.0 + ((s.GAIA_OFFSET_JD - 2451545.0) + time_gaia) / 365.25
    center, moved = direction(field.target, epoch)
    catalog_epoch = field.target["ref_epoch"]
    if center is None:
        out["reason"] = "missing GaiaSource centre coordinates"
        return out
    half_years = half_span_days / 365.25
    center_drift = motion_bound(field.target, epoch, half_years)
    static, unknown_members, inside = int(not moved), 0, []
    missing_motion, changing_membership = center_drift is None, False
    original_center, _ = direction(field.target, catalog_epoch)
    motion_margin = separation(center, original_center) + (center_drift or 0)
    target_id = s.source_id(field.target["source_id"])
    g = field.target["phot_g_mean_mag"]
    seen = {target_id}
    for row in sorted(field.neighbours, key=lambda row: row["source_id"]):
        sid = s.source_id(row["source_id"])
        if sid in seen:
            raise ValueError(f"Duplicated GaiaSource neighbour {sid} in cone {target_id}")
        seen.add(sid)
        xyz, moved = direction(row, epoch)
        if xyz is None:
            unknown_members += 1
            continue
        drift = motion_bound(row, epoch, half_years)
        missing_motion |= drift is None  # An unbounded mover anywhere in the cone could matter.
        dist = separation(center, xyz)
        if center_drift is None or drift is None:
            unknown_members += 1
            continue
        reach = center_drift + drift
        if dist + reach <= radius:
            inside.append((sid, row["phot_g_mean_mag"]))
            static += int(not moved)
        elif dist - reach <= radius:
            changing_membership = True
            unknown_members += 1
    out.update(neighbour_count=len(inside), neighbour_ids=[str(sid) for sid, _ in inside],
               static_positions=static)
    known = [mag for _, mag in inside if s.finite(mag)]
    missing_mags = len(inside) - len(known)
    reasons = []
    if missing_motion:
        reasons.append("missing Gaia proper motion away from reference epoch")
    if changing_membership:
        reasons.append("aperture membership can change within interval")
    if unknown_members:
        reasons.append("unknown Gaia aperture membership")
    if method != "aperture" or not s.positive(field.radius_arcsec) or radius + motion_margin > field.radius_arcsec:
        reasons.append("incomplete cone or pixel-only footprint")
    if not gaia_g_bounds_flux:
        if inside:
            reasons.append("in-aperture Gaia neighbour without an independent survey-band flux bound")
            if s.positive(depth):
                out["neighbour_can_explain"] = True
        elif not reasons:
            out.update(target_flux_fraction=1.0, max_neighbour_flux_fraction=0.0,
                       max_neighbour_fraction_lower_bound=0.0,
                       neighbour_can_explain=False if s.positive(depth) else None)
        out.update(complete=not reasons, reason=". ".join(reasons) if reasons else None)
        return out
    if not s.finite(g) or missing_mags:
        reasons.append("missing Gaia G photometry in aperture")
    if s.finite(g):
        magnitudes = [float(g), *map(float, known)]
        brightest = min(magnitudes)
        weights = [10.0 ** (-0.4 * (mag - brightest)) for mag in magnitudes]
        total, largest = math.fsum(weights), max(weights[1:], default=0.0)
        # With k unknown neighbours, the worst case for the largest
        # neighbour's share is when each unknown equals the known maximum.
        lower = largest / (total + (missing_mags + unknown_members) * largest)
        out["max_neighbour_fraction_lower_bound"] = lower
        # A ratio to the target does not depend on other neighbours' flux.
        # The largest guaranteed member supplies a lower bound even when
        # other members are unknown. Cap overflow for finite JSON evidence.
        ratio = largest / weights[0] if weights[0] else math.inf
        out["max_neighbour_to_target_flux_ratio_lower_bound"] = min(ratio, sys.float_info.max)
        if not (missing_mags or unknown_members or changing_membership or missing_motion):
            out.update(target_flux_fraction=weights[0] / total, max_neighbour_flux_fraction=largest / total)
            if not out["target_flux_fraction"]:
                reasons.append("unusable Gaia flux weights")
    complete = not reasons
    if s.positive(depth):
        lower = out["max_neighbour_fraction_lower_bound"]
        flag = bool(inside) if sign == "brightening" else lower is not None and lower >= depth
        out["neighbour_can_explain"] = flag if flag or complete else None
    out.update(complete=complete, reason=". ".join(reasons) if reasons else None)
    return out
