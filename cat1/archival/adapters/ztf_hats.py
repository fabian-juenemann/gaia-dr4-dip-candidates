"""Anonymous, byte-capped reads from the fixed IRSA ZTF DR24 HATS collection."""

from collections import defaultdict
import csv
from dataclasses import dataclass
from contextlib import contextmanager
import hashlib
import io
import re
from tempfile import TemporaryFile

from cat1 import egress, healpix_cone as hpc

from astropy import units as u
from astropy_healpix import HEALPix
import pyarrow.parquet as pq

URL = "https://ipac-irsa-ztf.s3.amazonaws.com/ztf/enhanced/dr24/lc/hats/"
PRIMARY = "ztf_dr24_lc-hats"
MARGIN = PRIMARY + "_margin_10arcsec"
INDEX = PRIMARY + "_index_objectid"
MARGIN_ARCSEC = 10.0
OBJECT_COLUMNS = ("objectid", "fieldid", "rcid", "filterid", "objra", "objdec")
EPOCH_COLUMNS = ("hmjd", "mag", "magerr", "catflags")
PROJECTION = (*OBJECT_COLUMNS, *(f"lightcurve.{name}" for name in EPOCH_COLUMNS))
BATCH_ROWS = 2048
PILOT_PIXELS = {"sparse": (5, 4616), "typical": (5, 768), "crowded": (6, 30627)}
PART_PATH = re.compile(r"dataset/Norder=(\d{1,2})/Dir=(\d{1,6})/Npix=(\d{1,6})(?:/part[0-9]{1,5}\.snappy)?\.parquet", re.ASCII)



class Public:
    """Only public filenames reach S3. ETags pin all ranges to the HEAD version."""

    def __init__(self, max_bytes, *, selective=True):
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("Positive ZTF byte cap required")
        self.purpose = "archival_selective" if selective else "calibration_archival_pilot"
        self.max_bytes = max_bytes
        self.bytes_read = 0
        self.metadata = {}
        self.session = egress.Session(self.purpose)

    def request(self, path, *, head=False, headers=None):
        if path != "collection.properties":
            member, _, asset = path.partition("/")
            part = PART_PATH.fullmatch(asset)
            if member not in (PRIMARY, MARGIN) or not (
                    asset in ("hats.properties", "partition_info.csv", "md5sums.txt") or part):
                raise ValueError("Expected a public HATS inventory or partition path")
            if part:
                order, directory, pixel = map(int, part.groups())
                if not 0 <= order <= 7 or not 0 <= pixel < 12 * 4**order or directory != pixel // 10000 * 10000:
                    raise ValueError("Invalid public HATS partition")
        pilot = self.purpose == "calibration_archival_pilot"
        if pilot and not head and self.bytes_read >= self.max_bytes:
            raise ValueError("ZTF input byte cap exceeded")
        response = self.session.request("HEAD" if head else "GET", URL + path,
                                        headers={"Accept-Encoding": "identity", **(headers or {})},
                                        stream=True, timeout=60,
                                        response_limit=self.max_bytes - self.bytes_read if pilot else None)
        if (response.status_code not in (200, 206) or pilot and (response.status_code != 200
                or "Content-Range" in response.headers or response.headers.get("Content-Encoding", "identity").lower() != "identity")):
            response.close()
            raise ValueError("Unexpected ZTF HTTP status")
        return response

    def read_body(self, response, size):
        if size < 0 or size > self.max_bytes - self.bytes_read:
            raise ValueError("ZTF input byte cap exceeded")
        if int(response.headers.get("Content-Length", -1)) != size:
            raise ValueError("Unexpected ZTF HTTP Content-Length")
        if hasattr(response, "read"):
            data = response.read(size)
        else:
            data = bytearray()
            for chunk in response.iter_content(64 * 1024):
                data.extend(chunk)
                if len(data) > size:
                    raise ValueError("Oversized ZTF response")
            data = bytes(data)
        self.bytes_read += len(data)
        if len(data) != size:
            raise ValueError("Short ZTF response")
        return data

    def get(self, path):
        with self.request(path) as response:
            data = self.read_body(response, int(response.headers["Content-Length"]))
            self.metadata[path] = dict(source_url=URL + path, etag=response.headers.get("ETag"),
                                       sha256=hashlib.sha256(data).hexdigest())
            return data.decode("utf-8")

    @contextmanager
    def file(self, path):
        if self.purpose == "archival_selective":
            with Ranges(self, path) as raw:
                yield raw
            return
        from cat1 import fetch_routed

        with fetch_routed.private_workspace(prefix="ztf-hats-") as scratch, TemporaryFile(dir=scratch) as raw:
            with self.request(path) as reply:
                size = int(reply.headers.get("Content-Length", -1))
                if (reply.status_code != 200 or not 0 < size <= self.max_bytes - self.bytes_read
                        or "Content-Range" in reply.headers
                        or reply.headers.get("Content-Encoding", "identity").lower() != "identity"):
                    raise ValueError("ZTF pilot requires a complete identity object within budget")
                count = 0
                digest = hashlib.md5(usedforsecurity=False)
                for chunk in reply.iter_content(8 * 1024**2):
                    count += len(chunk)
                    self.bytes_read += len(chunk)
                    if count > size:
                        raise ValueError("Oversized whole ZTF object")
                    digest.update(chunk)
                    raw.write(chunk)
                if count != size:
                    raise ValueError("Truncated whole ZTF object")
                raw.seek(0)
                raw.size = size
                raw.etag = reply.headers.get("ETag", "")
                raw.md5 = digest.hexdigest()
            yield raw


class Ranges(io.RawIOBase):
    def __init__(self, public, path):
        super().__init__()
        self.public, self.path, self.position = public, path, 0
        with public.request(path, head=True) as response:
            self.size = int(response.headers["Content-Length"])
            self.etag = response.headers["ETag"]
        if not self.etag or self.size <= 0:
            raise ValueError("Missing range object identity")

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.position, io.SEEK_END: self.size}
        position = base[whence] + offset
        if position < 0:
            raise ValueError("Negative seek")
        self.position = position
        return position

    def read(self, size=-1):
        start = self.position
        remain = max(0, self.size - start)
        size = remain if size is None or size < 0 else min(size, remain)
        if size == 0:
            return b""
        if size > self.public.max_bytes - self.public.bytes_read:
            raise ValueError("ZTF input byte cap exceeded")
        end = start + size - 1
        headers = {"Range": f"bytes={start}-{end}", "If-Match": self.etag}
        with self.public.request(self.path, headers=headers) as response:
            if (getattr(response, "status", getattr(response, "status_code", None)) != 206 or response.headers.get("ETag") != self.etag
                    or response.headers.get("Content-Range") != f"bytes {start}-{end}/{self.size}"):
                raise ValueError("Unpinned or unexpected ZTF range response")
            data = self.public.read_body(response, size)
        self.position += size
        return data

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[:len(data)] = data
        return len(data)


def properties(data):
    return dict(line.split("=", 1) for line in data.splitlines() if line and not line.startswith("#"))


def hp(order):
    return HEALPix(nside=1 << order, order="nested")


@dataclass(frozen=True)
class Part:
    member: str
    order: int
    pixel: int
    path: str
    md5: str

    @property
    def cell(self):
        return self.order, self.pixel


class Inventory:
    """Use published partition and checksum tables, not a bucket crawl or OID lookup."""

    def __init__(self, public):
        props = properties(public.get("collection.properties"))
        margin = properties(public.get(f"{MARGIN}/hats.properties"))
        primary = properties(public.get(f"{PRIMARY}/hats.properties"))
        if (props.get("hats_primary_table_url") != PRIMARY or props.get("default_margin") != MARGIN
                or props.get("all_indexes") != f"objectid {INDEX}"
                or float(margin["hats_margin_threshold"]) != MARGIN_ARCSEC
                or margin["hats_primary_table_url"] != PRIMARY
                or [primary["hats_col_ra"], primary["hats_col_dec"]] != ["objra", "objdec"]):
            raise ValueError("Unexpected ZTF HATS collection layout")
        self.index_name = INDEX  # Spatial planning does not need the object-ID reverse index.
        self.parts, self.counts, inventories = {}, {}, {}
        for member in (PRIMARY, MARGIN):
            cells = {}
            for row in csv.DictReader(io.StringIO(public.get(f"{member}/partition_info.csv"))):
                order, pixel = int(row["Norder"]), int(row["Npix"])
                if not 0 <= order <= 7 or not 0 <= pixel < 12 * 4**order or (order, pixel) in cells:
                    raise ValueError("Invalid or duplicate ZTF HATS partition")
                cells[order, pixel] = int(row["num_rows"]) if member == PRIMARY else None
            paths = defaultdict(list)
            inventories[member] = public.get(f"{member}/md5sums.txt")
            for line in inventories[member].splitlines():
                digest, path = line.split()
                if path in ("dataset/_metadata", "dataset/_common_metadata"):
                    continue
                found = PART_PATH.fullmatch(path)
                if not found or not re.fullmatch(r"[0-9a-f]{32}", digest):
                    raise ValueError("Unexpected entry in ZTF checksum inventory")
                order, directory, pixel = map(int, found.groups())
                if directory != pixel // 10000 * 10000 or (order, pixel) not in cells:
                    raise ValueError("ZTF checksums and pixel inventory disagree")
                paths[order, pixel].append(Part(member, order, pixel, f"{member}/{path}", digest))
            if paths.keys() != cells.keys():
                raise ValueError("Missing ZTF partition checksum")
            self.parts[member] = {key: tuple(sorted(items, key=lambda x: x.path)) for key, items in paths.items()}
            if member == PRIMARY:
                self.counts.update(cells)
        self.orders = sorted({order for order, _ in self.counts})
        for order, pixel in self.counts:
            if any((parent, pixel >> (2 * (order - parent))) in self.counts
                   for parent in self.orders if parent < order):
                raise ValueError("Overlapping primary ZTF HATS cells")

    def plan(self, ra, dec, radius_arcsec):
        if not 0 < radius_arcsec <= MARGIN_ARCSEC:
            raise ValueError("ZTF match radius must fit the documented margin")
        # A home cell with the documented margin already contains the full association cone.
        for order in self.orders:
            cell = order, int(hp(order).lonlat_to_healpix(ra * u.deg, dec * u.deg))
            if cell in self.counts and cell in self.parts[MARGIN]:
                return {cell}
        # At a hole or an absent margin, intersect the cone with the public partition table.
        return {(order, int(pixel)) for order in sorted(set(self.orders) | {o for o, _ in self.parts[MARGIN]})
                for pixel in hpc.cone_pixels(float(ra), float(dec), float(radius_arcsec), order)
                if (order, int(pixel)) in self.counts or (order, int(pixel)) in self.parts[MARGIN]}

    def files(self, cells):
        return [part for cell in sorted(cells) for member in (PRIMARY, MARGIN)
                for part in self.parts[member].get(cell, ())]


def batches(stream, *, row_groups=None):
    """Project nested leaves, not the complete lightcurve struct."""
    f = stream if isinstance(stream, pq.ParquetFile) else pq.ParquetFile(stream, pre_buffer=False)
    leaves = {f.schema.column(i).path.split(".list.")[0] for i in range(len(f.schema))}
    if not set(PROJECTION).issubset(leaves):
        raise ValueError("Unexpected ZTF photometry projection")
    yield from f.iter_batches(batch_size=BATCH_ROWS, columns=list(PROJECTION), row_groups=row_groups,
                              use_threads=False)
