"""Survey-only, fixed-partition pilot with empirical scatter versus magnitude."""

from collections import defaultdict
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from .bulk import object_id
from .measure import robust, unique_epochs
from .ogle import Catalog, FIXED_PILOT, photometry


def binned_scatter(samples):
    bins = defaultdict(list)
    for (band, _), rows in samples.items():
        good = [row.mag for row in unique_epochs(rows) if not row.flags]
        scatter = robust(good)
        if scatter is not None:
            magnitude = int(np.floor(np.median(good)))
            bins[band, magnitude].append((scatter, len(good)))
    return [dict(band=band, mag_bin=[magnitude, magnitude + 1], stars=len(values),
                 median_scatter_mag=float(np.median([value[0] for value in values])),
                 median_good_epochs=float(np.median([value[1] for value in values])))
            for (band, magnitude), values in sorted(bins.items())]


def pilot(adapter):
    result = []
    for density in ("sparse", "typical", "crowded"):
        start, byte_start = time.monotonic(), adapter.public.bytes_read
        samples = defaultdict(list)
        partitions = set()
        scanned = 0
        if adapter.survey == "ogle":
            directory, arc = FIXED_PILOT[density]
            cat = Catalog(directory, arc, ((0, 0, 180),))
            chosen = {r.object_id: r for r in sorted(adapter.identities(cat), key=lambda r: r.object_id)[:128]}
            partitions.add(directory)
            for obj, band, url, member, data in adapter.curves(cat, chosen):
                points = list(photometry(data, chosen[obj], directory, band, url, member, False))
                samples[band, obj].extend(points)
                scanned += len(points)
        else:
            if adapter.survey == "wise":
                batches = adapter.batches({adapter.pilot_cells[density]}, years=("year8",), pilot=True)
                id_col = "allwise_cntr"
            else:
                leaf = adapter.home(adapter.pilot_positions[density])
                if leaf is None:
                    raise ValueError(f"No public PS1 pilot leaf for {density}")
                batches = adapter.batches({leaf})
                id_col = "objID"
            for part, url, batch in batches:
                partitions.add(part)
                scanned += batch.num_rows
                keys = batch[id_col]
                if not pa.types.is_integer(keys.type):
                    raise ValueError("Pilot object IDs must have an Arrow integer type")
                if keys.null_count:
                    keys = pc.fill_null(keys, 0)
                ids = keys.to_numpy(zero_copy_only=True)
                picks = np.flatnonzero((ids > 0) & (((ids >> 8) ^ ids) % 512 == 0))
                for row in batch.take(picks).to_pylist():
                    if adapter.survey == "wise" and (row["n_allwise"] != 1 or row["r_allwise"] is None
                                                    or not 0 <= row["r_allwise"] <= 1):
                        continue
                    for sample in adapter.samples(row, part, part, url):
                        samples[sample.band, object_id(row[id_col])].append(sample)
        if not partitions:
            raise ValueError(f"Missing expected public pilot partition for {density}")
        result.append(dict(density=density, partitions=sorted(partitions), scanned_rows=scanned,
                           bytes_read=adapter.public.bytes_read - byte_start, seconds=time.monotonic() - start,
                           sample=("classified variables only" if adapter.survey == "ogle"
                                   else "native positional associations, not certified non-variable controls"),
                           scatter_vs_magnitude=binned_scatter(samples)))
    return dict(survey=adapter.survey, release=adapter.release, mode="pilot", total_bytes_read=adapter.public.bytes_read,
                partitions=result)
