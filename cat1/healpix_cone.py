"""Guaranteed-inclusive nested HEALPix cone search shared across production code.

`astropy_healpix` 2.0.1 `HEALPix.cone_search_lonlat` / `cone_search_skycoord` is NOT
inclusive (misses pixels overlapping a cone near pixel edges). This module provides a
single exact-by-construction inclusive cone query built on `astropy_healpix.core`
(`xyz_to_healpix`, `healpix_to_xyz`, `neighbours`) with no extra dependencies.

Mathematical completeness guarantee (zero misses):
1. Nested HEALPix hierarchy: Gorski et al. (2005), ApJ 622, 759, Sect. 2 & Fig. 4:
   each nested pixel p at order k (Nside = 2**k) is partitioned exactly by its four
   children {4p, 4p+1, 4p+2, 4p+3} at order k+1.
2. Exact maximum centre-to-boundary pixel radius r_max(Nside): HEALPix C++ library
   T_Healpix_Base::max_pixrad() (healpix_base.cc, M. Reinecke / Gorski et al. 2005):
   "va.set_z_phi(2./3., pi/(4*nside_)); t1 = 1.-1./nside_; t1*=t1;
    vb.set_z_phi(1-t1/3, 0); return v_angle(va, vb);"
   giving sup_{p, x in p} d(center(p), x) on the unit sphere S^2.
3. Connected 8-neighbour expansion: astropy_healpix 2.0.1 core.py:638-648
   (`neighbours`): "Array giving the neighbours starting SW and rotating clockwise...
   Some HEALPix pixels do not have all 8 neighbours. In these cases, the corresponding
   entry in the returned array has the value of -1". Every pixel sharing an edge or
   vertex with p appears in `neighbours(p)`. Because any geodesic cap B(C, R) with
   R < pi is geodesically star-shaped from C, any point x in p intersect B(C, R) is
   joined to C by a shortest geodesic inside B(C, R); every pixel q crossed along that
   path satisfies d(C, center(q)) <= R + r_max(2**k) by the spherical triangle
   inequality, so BFS from the pixel containing C visits every touching pixel.
4. Conservative nested quadtree pruning: for boundary candidates with
   R < d(C, center(p)) <= R + r_max(2**k), subdividing surviving sub-pixels up to
   `refine_steps` levels keeps a sub-pixel whenever d(C, center(sub)) <= R + r_max(2**m)
   and immediately confirms p if any sub-pixel centre has d <= R. Any touching pixel
   has a descendant containing x in p intersect B(C, R) that satisfies the bound at
   every level and can never be pruned.
"""

import math

import numpy as np
from astropy_healpix.core import healpix_to_xyz, neighbours, xyz_to_healpix

# technical: astropy_healpix.core passes nside as np.intc (signed 32-bit int), so 2**29
# is the largest power-of-two nside; orders outside 0..29 fail closed with ValueError.
MAX_ORDER = 29
# Rule 28: Quadtree boundary-refinement depth 10 (fact = 1024, 1/1024 pixel width). No
# literature optimum found (searched 2026-12-09; HEALPix C++ query_disc_inclusive uses
# power-of-two fact >= 4). Tightens the conservative superset only (Theorem 2: never
# drops a touching pixel) and converges on both litproj (853 regions) and kepler_cells
# (822 cells). Chosen before projection run.
DEFAULT_REFINE_STEPS = 10
# technical: IEEE-754 float64 rounding slack (~0.2 microarcsec, ~4500 * eps) that
# strictly widens distance bounds so floating-point roundoff cannot drop a grazing pixel.
_FP_EPS_RAD = 1e-12
_CHILD_OFFSETS = np.arange(4, dtype=np.int64)


def max_pixrad(order: int) -> float:
    """Return exact maximum angular centre-to-boundary radius (radians) at HEALPix order."""
    if type(order) is not int or not 0 <= order <= MAX_ORDER:
        raise ValueError(f"HEALPix order must be an int in 0..{MAX_ORDER}, got {order!r}")
    nside = 1 << order
    z_a = 2.0 / 3.0
    phi_a = math.pi / (4.0 * nside)
    sin_a = math.sqrt(1.0 - z_a * z_a)
    va_x, va_y, va_z = sin_a * math.cos(phi_a), sin_a * math.sin(phi_a), z_a
    t1 = 1.0 - 1.0 / nside
    z_b = 1.0 - (t1 * t1) / 3.0
    sin_b = math.sqrt(max(0.0, 1.0 - z_b * z_b))
    vb_x, vb_y, vb_z = sin_b, 0.0, z_b
    cx = va_y * vb_z - va_z * vb_y
    cy = va_z * vb_x - va_x * vb_z
    cz = va_x * vb_y - va_y * vb_x
    dot = va_x * vb_x + va_y * vb_y + va_z * vb_z
    return math.atan2(math.sqrt(cx * cx + cy * cy + cz * cz), dot)


_MAX_PIXRAD = tuple(max_pixrad(o) for o in range(MAX_ORDER + 1))


def _chord_sq(angle_rad: float) -> float:
    if angle_rad >= math.pi:
        return 4.0
    if angle_rad <= 0.0:
        return 0.0
    half = math.sin(0.5 * angle_rad)
    return 4.0 * half * half


def cone_pixels_rad(
    ra_deg: float,
    dec_deg: float,
    radius_rad: float,
    order: int,
    *,
    refine_steps: int = DEFAULT_REFINE_STEPS,
) -> np.ndarray:
    """Return sorted unique nested int64 HEALPix pixels guaranteed to cover cone (ra, dec, radius_rad)."""
    if type(order) is not int or not 0 <= order <= MAX_ORDER:
        raise ValueError(f"HEALPix order must be an int in 0..{MAX_ORDER}, got {order!r}")
    if type(refine_steps) is not int or refine_steps < 0:
        raise ValueError(f"refine_steps must be a non-negative int, got {refine_steps!r}")
    ra = float(ra_deg)
    dec = float(dec_deg)
    rad = float(radius_rad)
    if not (math.isfinite(ra) and math.isfinite(dec) and math.isfinite(rad)):
        raise ValueError("ra_deg, dec_deg, and radius_rad must be finite")
    if not -90.0 <= dec <= 90.0:
        raise ValueError(f"dec_deg must lie in [-90, 90], got {dec!r}")
    if rad < 0.0:
        raise ValueError(f"Cone radius must be non-negative, got {rad!r}")

    nside = 1 << order
    if rad >= math.pi:
        return np.arange(12 * nside * nside, dtype=np.int64)

    lon = math.radians(ra)
    lat = math.radians(dec)
    clat = math.cos(lat)
    cx, cy, cz = clat * math.cos(lon), clat * math.sin(lon), math.sin(lat)

    p0 = int(xyz_to_healpix(cx, cy, cz, nside, order="nested"))
    r_sq = _chord_sq(rad + _FP_EPS_RAD)
    bound_sq = _chord_sq(rad + _MAX_PIXRAD[order] + _FP_EPS_RAD)

    visited = {p0}
    inside = [p0]
    boundary = []
    frontier = np.array([p0], dtype=np.int64)

    while frontier.size:
        with np.errstate(invalid="ignore"):
            nbrs = neighbours(frontier, nside, order="nested").ravel()
        cand_list = []
        for pix in nbrs.tolist():
            if pix >= 0 and pix not in visited:
                visited.add(pix)
                cand_list.append(pix)
        if not cand_list:
            break
        cand = np.array(cand_list, dtype=np.int64)
        x, y, z = healpix_to_xyz(cand, nside, order="nested")
        d_sq = (x - cx) ** 2 + (y - cy) ** 2 + (z - cz) ** 2
        keep_mask = d_sq <= bound_sq
        if not np.any(keep_mask):
            break
        kept = cand[keep_mask]
        kept_d_sq = d_sq[keep_mask]
        in_mask = kept_d_sq <= r_sq
        if np.any(in_mask):
            inside.extend(kept[in_mask].tolist())
        if np.any(~in_mask):
            boundary.extend(kept[~in_mask].tolist())
        frontier = kept

    if boundary:
        max_depth = min(refine_steps, MAX_ORDER - order)
        parents = np.array(boundary, dtype=np.int64)
        subpix = parents.copy()
        for depth in range(1, max_depth + 1):
            child_order = order + depth
            child_nside = 1 << child_order
            subpix = ((subpix[:, None] << 2) | _CHILD_OFFSETS).ravel()
            parents = np.repeat(parents, 4)
            x, y, z = healpix_to_xyz(subpix, child_nside, order="nested")
            d_sq = (x - cx) ** 2 + (y - cy) ** 2 + (z - cz) ** 2
            hit = d_sq <= r_sq
            if np.any(hit):
                confirmed = np.unique(parents[hit])
                inside.extend(confirmed.tolist())
                still = ~np.isin(parents, confirmed)
                subpix, parents, d_sq = subpix[still], parents[still], d_sq[still]
                if not subpix.size:
                    break
            c_bound_sq = _chord_sq(rad + _MAX_PIXRAD[child_order] + _FP_EPS_RAD)
            keep = d_sq <= c_bound_sq
            subpix, parents = subpix[keep], parents[keep]
            if not subpix.size:
                break
        if parents.size:
            inside.extend(np.unique(parents).tolist())

    return np.sort(np.array(inside, dtype=np.int64))


def cone_pixels(
    ra_deg: float,
    dec_deg: float,
    radius_arcsec: float,
    order: int,
    *,
    refine_steps: int = DEFAULT_REFINE_STEPS,
) -> np.ndarray:
    """Return sorted unique nested int64 HEALPix pixels guaranteed to cover cone (ra, dec, radius_arcsec)."""
    rad_arcsec = float(radius_arcsec)
    if not math.isfinite(rad_arcsec) or rad_arcsec < 0.0:
        raise ValueError(f"radius_arcsec must be finite and non-negative, got {radius_arcsec!r}")
    return cone_pixels_rad(ra_deg, dec_deg, math.radians(rad_arcsec / 3600.0), order, refine_steps=refine_steps)
