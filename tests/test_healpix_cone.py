"""Guard and unit tests for guaranteed-inclusive nested HEALPix cone search."""

import ast
import math
from pathlib import Path

from astropy import units as u
from astropy_healpix import HEALPix
from astropy_healpix.core import xyz_to_healpix
import numpy as np
import pytest

from cat1 import healpix_cone as hpc

ROOT = Path(__file__).resolve().parents[1]
FORBIDDEN_CONE_CALLS = frozenset({
    "cone_search_lonlat",
    "cone_search_skycoord",
    "healpix_cone_search",
    "query_disc",
})
PRODUCTION_DIRS = ("cat1", "cloud", "tools")


def _offset_unit_vectors(ra_deg: np.ndarray, dec_deg: np.ndarray, radii_rad: np.ndarray, pas_rad: np.ndarray):
    """Exact spherical offsets on S^2 at angular distances radii_rad and position angles pas_rad."""
    lon = np.deg2rad(ra_deg)[:, None, None]
    lat = np.deg2rad(dec_deg)[:, None, None]
    sin_lon, cos_lon = np.sin(lon), np.cos(lon)
    sin_lat, cos_lat = np.sin(lat), np.cos(lat)

    cx, cy, cz = cos_lat * cos_lon, cos_lat * sin_lon, sin_lat
    nx, ny, nz = -sin_lat * cos_lon, -sin_lat * sin_lon, cos_lat
    ex, ey = -sin_lon, cos_lon

    r = radii_rad[None, :, None]
    pa = pas_rad[None, None, :]
    cos_r, sin_r = np.cos(r), np.sin(r)
    cos_pa, sin_pa = np.cos(pa), np.sin(pa)

    ux = cos_r * cx + sin_r * (cos_pa * nx + sin_pa * ex)
    uy = cos_r * cy + sin_r * (cos_pa * ny + sin_pa * ey)
    uz = cos_r * cz + sin_r * (cos_pa * nz)
    return ux, uy, uz


@pytest.mark.parametrize("order", [5, 6, 9, 10])
@pytest.mark.parametrize("radius_arcsec", [5.0, 20.0, 301.0])
def test_random_sky_zero_misses(order: int, radius_arcsec: float):
    """3,000 random cones per (order, radius) across 0.5/0.9/0.99/1.0 * radius x 24 PAs have 0 misses."""
    n_cones = 3000
    rng = np.random.default_rng(20261209 + order * 1000 + int(radius_arcsec))
    ras = rng.uniform(0.0, 360.0, size=n_cones)
    decs = np.rad2deg(np.arcsin(rng.uniform(-1.0, 1.0, size=n_cones)))
    radii_rad = np.deg2rad(np.array([0.5, 0.9, 0.99, 1.0]) * (radius_arcsec / 3600.0))
    pas_rad = np.deg2rad(np.arange(0.0, 360.0, 15.0))  # 24 position angles

    ux, uy, uz = _offset_unit_vectors(ras, decs, radii_rad, pas_rad)
    nside = 1 << order
    # Shape: (n_cones, 4, 24) -> (n_cones, 96)
    point_pixels = xyz_to_healpix(ux.ravel(), uy.ravel(), uz.ravel(), nside, order="nested").reshape(n_cones, -1)

    misses = 0
    for i in range(n_cones):
        got = set(hpc.cone_pixels(float(ras[i]), float(decs[i]), radius_arcsec, order).tolist())
        required = set(point_pixels[i].tolist())
        if not required <= got:
            misses += 1
    assert misses == 0, f"order={order}, radius={radius_arcsec}\": {misses}/{n_cones} cones missed a pixel"


def test_r481_named_cases_and_boundary_rings():
    """Both r481 named cases and all 24-PA rings up to 301 arcsec return every touched order-6 pixel."""
    order = 6
    nside = 1 << order
    hp = HEALPix(nside=nside, order="nested", frame="icrs")
    pas_rad = np.deg2rad(np.arange(0.0, 360.0, 15.0))
    ring_radii = np.deg2rad(np.array([0.5, 1.0, 50.0, 150.0, 210.0, 211.0, 300.0, 301.0]) / 3600.0)

    named = [
        ((167.834169, 56.546714), (167.8148640, 56.5556401), 6083),
        ((7.622291, 46.647693), (7.622159, 46.647430), 2766),
    ]
    for (ra, dec), (pt_ra, pt_dec), expected_pix in named:
        got = set(hpc.cone_pixels(ra, dec, 301.0, order).tolist())
        pt_pix = int(hp.lonlat_to_healpix(pt_ra * u.deg, pt_dec * u.deg))
        assert pt_pix == expected_pix
        assert expected_pix in got
        ux, uy, uz = _offset_unit_vectors(np.array([ra]), np.array([dec]), ring_radii, pas_rad)
        ring_pix = set(xyz_to_healpix(ux.ravel(), uy.ravel(), uz.ravel(), nside, order="nested").tolist())
        assert ring_pix <= got


def test_max_pixrad_bounds_all_pixel_boundaries():
    """Reinecke exact max_pixrad matches or exceeds all sampled boundary radii for orders 0..5."""
    for order in range(6):
        nside = 1 << order
        hp = HEALPix(nside=nside, order="nested")
        pix = np.arange(hp.npix, dtype=np.int64)
        cx, cy, cz = hp.healpix_to_xyz(pix)
        lon, lat = hp.boundaries_lonlat(pix, step=8)
        lon_r, lat_r = lon.to_value(u.rad), lat.to_value(u.rad)
        bx, by, bz = np.cos(lat_r) * np.cos(lon_r), np.cos(lat_r) * np.sin(lon_r), np.sin(lat_r)
        chord = np.sqrt((bx - cx[:, None]) ** 2 + (by - cy[:, None]) ** 2 + (bz - cz[:, None]) ** 2)
        obs_max = float(np.max(2.0 * np.arcsin(np.minimum(1.0, 0.5 * chord))))
        assert obs_max <= hpc.max_pixrad(order) + 1e-14


def test_poles_wraparound_zero_fullsky_and_invalid_inputs():
    """Edge geometry (poles, RA wrap, zero/full-sky radius, 7-neighbour corners) and fail-closed validation."""
    # North & south poles at order 4: all 4 polar cap pixels meet at the pole.
    for pole_dec in (90.0, -90.0):
        pix = set(hpc.cone_pixels(0.0, pole_dec, 60.0, 4).tolist())
        assert len(pix) >= 4
    # RA=0/360 wraparound includes both sides of the prime meridian.
    hp5 = HEALPix(nside=32, order="nested")
    left = int(hp5.lonlat_to_healpix(359.9999 * u.deg, 0.0 * u.deg))
    right = int(hp5.lonlat_to_healpix(0.0001 * u.deg, 0.0 * u.deg))
    assert {left, right} <= set(hpc.cone_pixels(359.9999, 0.0, 2.0, 5).tolist())
    # Zero radius still returns at least the home pixel; pi radius returns full sky.
    home = int(hp5.lonlat_to_healpix(45.0 * u.deg, 10.0 * u.deg))
    assert home in set(hpc.cone_pixels(45.0, 10.0, 0.0, 5).tolist())
    assert hpc.cone_pixels_rad(0.0, 0.0, math.pi, 1).tolist() == list(range(48))
    # 7-neighbour base-pixel corner (z = 2/3, ra = 45 deg).
    corner_dec = math.degrees(math.asin(2.0 / 3.0))
    assert len(hpc.cone_pixels(45.0, corner_dec, 120.0, 6)) >= 3

    for bad_call in (
        lambda: hpc.max_pixrad(-1),
        lambda: hpc.max_pixrad(30),
        lambda: hpc.max_pixrad(True),
        lambda: hpc.cone_pixels(0.0, 0.0, -1.0, 6),
        lambda: hpc.cone_pixels(0.0, 91.0, 10.0, 6),
        lambda: hpc.cone_pixels(math.nan, 0.0, 10.0, 6),
        lambda: hpc.cone_pixels(0.0, 0.0, math.inf, 6),
        lambda: hpc.cone_pixels(0.0, 0.0, 10.0, 6, refine_steps=-1),
        lambda: hpc.cone_pixels_rad(0.0, 0.0, -0.1, 6),
    ):
        with pytest.raises(ValueError):
            bad_call()


def test_repo_guard_no_raw_healpix_cone_search_outside_helper():
    """Fail if any production module (cat1/, cloud/, tools/) calls non-inclusive cone search or query_disc."""
    violations: list[str] = []
    helper_rel = Path("cat1/healpix_cone.py")
    for top in PRODUCTION_DIRS:
        for path in sorted((ROOT / top).rglob("*.py")):
            rel = path.relative_to(ROOT)
            if rel == helper_rel:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(rel))
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    func = node.func
                    name = func.attr if isinstance(func, ast.Attribute) else (func.id if isinstance(func, ast.Name) else None)
                    if name in FORBIDDEN_CONE_CALLS:
                        violations.append(f"{rel}:{node.lineno}: call to {name}")
                elif isinstance(node, ast.ImportFrom):
                    for alias in node.names:
                        if alias.name in FORBIDDEN_CONE_CALLS:
                            violations.append(f"{rel}:{node.lineno}: import of {alias.name}")
    assert not violations, "Production code must use cat1.healpix_cone:\n" + "\n".join(violations)
