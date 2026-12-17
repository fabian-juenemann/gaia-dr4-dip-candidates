"""Exact spherical neighbour matching of DR4 GaiaSource positions at J2017.5."""

import numpy as np
import pyarrow as pa
from scipy.spatial import cKDTree


EPOCH = 2017.5
RADIUS_ARCSEC = 10
RADIUS_RAD = np.deg2rad(RADIUS_ARCSEC / 3600)
# Allow for rounding in the conversion from coordinates to unit vectors.
ANGLE_EPS = 4 * np.finfo(np.float64).eps
COLUMNS = ("source_id", "ra", "dec", "ref_epoch")
FIELDS = (pa.field("is_target", pa.bool_(), nullable=False),
          pa.field("target_id", pa.int64(), nullable=False),
          pa.field("separation_arcsec", pa.float64(), nullable=False))


def check_schema(schema):
    for name in COLUMNS:
        expected = pa.int64() if name == "source_id" else pa.float64()
        if schema.names.count(name) != 1 or schema.field(name).type != expected:
            raise ValueError(f"GaiaSource {name} must be {expected}")


def valid_positions(ra, dec):
    return (np.isfinite(ra) & np.isfinite(dec) & (ra >= 0) & (ra < 360)
            & (dec >= -90) & (dec <= 90))


def unit_vectors(ra, dec):
    # The same representation on both sides of RA=0 and at both poles.
    lon, lat = np.deg2rad(ra), np.deg2rad(dec)
    cos_lat = np.where(np.abs(dec) == 90, 0.0, np.cos(lat))
    xyz = np.column_stack((cos_lat * np.cos(lon), cos_lat * np.sin(lon), np.sin(lat)))
    return xyz / np.linalg.norm(xyz, axis=1)[:, None]


class NeighbourIndex:
    def __init__(self, coordinates):
        ids = sorted(coordinates)
        self.ids = np.array(ids, dtype=np.int64)
        points = np.array([coordinates[sid] for sid in ids], dtype=np.float64)
        if not len(ids) or not valid_positions(*points.T).all():
            raise ValueError("Invalid GaiaSource target coordinates")
        self.tree = cKDTree(unit_vectors(*points.T))

    def select(self, batch, is_target):
        ra, dec, epoch = (batch[name].to_numpy(zero_copy_only=False) for name in COLUMNS[1:])
        valid = valid_positions(ra, dec)
        if np.any(valid & (epoch != EPOCH)):
            raise ValueError("GaiaSource coordinates must use ref_epoch J2017.5")
        targets = is_target.to_numpy(zero_copy_only=False)
        candidates = np.flatnonzero(valid & ~targets)
        vectors = unit_vectors(ra[candidates], dec[candidates])
        # Chord distance is monotonic with angle. This is a global, exact nearest query (eps=0).
        _, closest = self.tree.query(vectors, distance_upper_bound=2 * np.sin(RADIUS_RAD / 2) + ANGLE_EPS)
        hit = closest < len(self.ids)
        nearest = self.tree.data[closest[hit]]
        vectors = vectors[hit]
        angles = np.arctan2(np.linalg.norm(np.cross(vectors, nearest), axis=1),
                            np.einsum("ij,ij->i", vectors, nearest))
        within = angles <= RADIUS_RAD + ANGLE_EPS
        rows = candidates[hit][within]

        keep = targets.copy()
        keep[rows] = True
        target_ids = np.zeros(batch.num_rows, dtype=np.int64)
        target_ids[rows] = self.ids[closest[hit][within]]
        target_ids[targets] = batch["source_id"].filter(is_target).to_numpy()
        separation = np.zeros(batch.num_rows, dtype=np.float64)
        separation[rows] = np.rad2deg(angles[within]) * 3600
        return batch.filter(pa.array(keep)), [pa.array(col[keep]) for col in (targets, target_ids, separation)]
