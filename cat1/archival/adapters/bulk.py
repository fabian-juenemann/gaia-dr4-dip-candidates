"""Anonymous bulk transport and local spatial selection shared by three adapters."""

from collections import defaultdict
import hashlib
import io
import re
from tempfile import TemporaryFile
from urllib.parse import quote, urlsplit
from xml.etree import ElementTree

from astropy import units as u
from astropy_healpix import HEALPix
import numpy as np
import pyarrow.parquet as pq
from cat1 import egress, healpix_cone as hpc
from scipy.spatial import cKDTree

from .. import blend, schema as s

WISE_HOST = "nasa-irsa-wise.s3.us-west-2.amazonaws.com"
PS1_HOST = "stpubdata.s3.us-east-1.amazonaws.com"
OGLE_HOST = "www.astrouw.edu.pl"
HOSTS = {WISE_HOST, PS1_HOST, OGLE_HOST}
S3 = "{http://s3.amazonaws.com/doc/2006-03-01/}"
MARGIN_ARCSEC = 10
CHUNK = 8 * 1024**2


def public_url(host, key):
    if (host not in HOSTS or key.startswith("/") or ".." in key.split("/")
            or not re.fullmatch(r"[a-zA-Z0-9._/=+-]*", key)):
        raise ValueError("Invalid public survey asset path")
    return f"https://{host}/{quote(key, safe='/=')}"


class Public:
    """Only fixed public hosts, without credentials, redirects or user-derived query strings."""

    def __init__(self, max_bytes, *, selective=True):
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("A positive public transfer budget in bytes is required")
        self.max_bytes = max_bytes
        self.bytes_read = 0
        self.assets = {}
        self.selective = selective
        self.session = egress.Session("archival_selective" if selective else "calibration_archival_pilot")  # No netrc, ambient credentials or proxy authentication.
        self.session.headers["Accept-Encoding"] = "identity"

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.session.close()

    def request(self, method, url, *, params=None, headers=None, status=200):
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.netloc not in HOSTS or parsed.query or parsed.fragment:
            raise ValueError("Only anonymous HTTPS survey bulk assets are allowed")
        if not self.selective and method == "GET" and self.bytes_read >= self.max_bytes:
            raise ValueError("Public transfer would exceed the byte budget")
        reply = self.session.request(method, url, params=params, headers=headers,
                                     stream=True, allow_redirects=False, timeout=(15, 60),
                                     response_limit=None if self.selective else self.max_bytes - self.bytes_read)
        if reply.status_code != status:
            code = reply.status_code
            reply.close()
            raise ValueError(f"Unexpected public HTTP status {code} for {url}")
        return reply

    def consume(self, reply, limit):
        declared = reply.headers.get("Content-Length")
        if declared is not None and int(declared) > min(limit, self.max_bytes - self.bytes_read):
            raise ValueError("Public transfer would exceed the byte budget")
        count = 0
        while True:
            room = min(limit - count, self.max_bytes - self.bytes_read)
            data = reply.raw.read(min(CHUNK, room + 1))
            if not data:
                break
            count += len(data)
            self.bytes_read += len(data)
            if len(data) > room:
                raise ValueError("Public transfer exceeded the byte budget")
            yield data
        if declared is not None and count != int(declared):
            raise ValueError("Truncated public object")

    def remember(self, url, headers, *, size=None, digest=None):
        entry = {
            "source_url": url, "etag": headers.get("ETag"), "last_modified": headers.get("Last-Modified"),
            "checksum_headers": {k.lower(): v for k, v in headers.items()
                                 if k.lower().startswith("x-amz-checksum-") or k.lower() in ("digest", "content-md5")},
            "source_size": size, "source_sha256": digest,
        }
        if self.assets.setdefault(url, entry) != entry:
            raise ValueError("Survey asset identity changed during the scan")
        return entry

    def download(self, url, sink, *, limit):
        digest = hashlib.sha256()
        count = 0
        with self.request("GET", url) as reply:
            if ("Content-Range" in reply.headers or reply.headers.get("Content-Encoding", "identity").lower() != "identity"):
                raise ValueError("Expected complete identity-encoded survey object")
            for block in self.consume(reply, limit):
                digest.update(block)
                sink.write(block)
                count += len(block)
            return self.remember(url, reply.headers, size=count, digest=digest.hexdigest())

    def read(self, url, *, limit=64 * 1024**2):
        buf = io.BytesIO()
        asset = self.download(url, buf, limit=limit)
        return buf.getvalue(), asset

    def s3_keys(self, host, prefix):
        if host not in (WISE_HOST, PS1_HOST):
            raise ValueError("Invalid S3 host")
        public_url(host, prefix)
        params = {"list-type": "2", "prefix": prefix}
        seen = set()
        while True:
            with self.request("GET", public_url(host, ""), params=params) as reply:
                root = ElementTree.fromstring(b"".join(self.consume(reply, 4 * 1024**2)))
            if root.tag != S3 + "ListBucketResult" or root.findtext(S3 + "Prefix") != prefix:
                raise ValueError("Unexpected S3 listing")
            for item in root.findall(S3 + "Contents"):
                key = item.findtext(S3 + "Key")
                if key is None or not key.startswith(prefix) or key in seen:
                    raise ValueError("Unexpected key in S3 listing")
                seen.add(key)
                yield key, item.findtext(S3 + "ETag")
            if root.findtext(S3 + "IsTruncated") == "false":
                break
            token = root.findtext(S3 + "NextContinuationToken")
            if not token or token == params.get("continuation-token"):
                raise ValueError("Invalid S3 pagination")
            params["continuation-token"] = token

    def parquet(self, url, columns, *, etag=None):
        def batches(raw):
            file = pq.ParquetFile(raw)
            if not set(columns) <= set(file.schema_arrow.names):
                raise ValueError(f"Survey schema drift at {url}: missing {sorted(set(columns) - set(file.schema_arrow.names))}")
            yield from file.iter_batches(batch_size=65536, columns=columns, use_threads=False)

        if getattr(self, "selective", True):
            with RangeFile(self, url, etag) as raw:
                yield from batches(raw)
        else:
            from cat1 import fetch_routed

            with fetch_routed.private_workspace(prefix="survey-parquet-") as scratch, TemporaryFile(dir=scratch) as raw:
                asset = self.download(url, raw, limit=self.max_bytes - self.bytes_read)
                if etag is not None and asset["etag"] != etag:
                    raise ValueError("Changed S3 object since the fixed pilot listing")
                raw.seek(0)
                yield from batches(raw)


class RangeFile(io.RawIOBase):
    """Seekable Parquet input with measured range bytes and pinned object identity."""

    def __init__(self, public, url, listed_etag):
        super().__init__()
        self.public, self.url, self.pos = public, url, 0
        with public.request("HEAD", url) as reply:
            try:
                self.size = int(reply.headers.get("Content-Length"))
            except (TypeError, ValueError) as exc:
                raise ValueError("Invalid or missing Content-Length for survey object") from exc
            if self.size <= 0:
                raise ValueError("Invalid Content-Length for survey object")
            self.etag = reply.headers.get("ETag")
            if not self.etag or (listed_etag is not None and listed_etag != self.etag):
                raise ValueError("Missing or changed S3 object identity")
            public.remember(url, reply.headers, size=self.size)

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        start = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}[whence]
        if start + offset < 0:
            raise ValueError("Negative seek in survey object")
        self.pos = start + offset
        return self.pos

    def read(self, size=-1):
        size = -1 if size is None else size
        stop = self.size if size < 0 else min(self.pos + size, self.size)
        out = io.BytesIO()
        while self.pos < stop:
            end = min(stop, self.pos + CHUNK) - 1
            wanted = end - self.pos + 1
            headers = {"Range": f"bytes={self.pos}-{end}", "If-Match": self.etag}
            with self.public.request("GET", self.url, headers=headers, status=206) as reply:
                if (reply.headers.get("Content-Range") != f"bytes {self.pos}-{end}/{self.size}"
                        or reply.headers.get("ETag") != self.etag):
                    raise ValueError("Survey range or object identity does not match request")
                start = out.tell()
                for block in self.public.consume(reply, wanted):
                    out.write(block)
                if out.tell() - start != wanted:
                    raise ValueError("Truncated survey range")
            self.pos = end + 1
        return out.getvalue()


def healpix(order):
    return HEALPix(nside=1 << order, order="nested", frame="icrs")


def sky_cells(order, caps):
    return {int(pixel) for ra, dec, margin in caps for pixel in
            hpc.cone_pixels(float(ra), float(dec), float(margin), order)}


def cells(order, positions, margin_arcsec=MARGIN_ARCSEC):
    return sky_cells(order, ((ra, dec, margin_arcsec) for ra, dec in positions))


def xyz(ra, dec):
    lon, lat = np.deg2rad(ra), np.deg2rad(dec)
    return np.column_stack((np.cos(lon) * np.cos(lat), np.sin(lon) * np.cos(lat), np.sin(lat)))


def julian_year(jd, offset):
    # For catalogue proper motion, not the photometric clock conversion.
    return 2000.0 + ((offset - 2451545.0) + jd) / 365.25


def chord(arcsec):
    return 2 * np.sin(np.deg2rad(min(180.0, arcsec / 3600)) / 2)


def motion_margin(cone, epochs):
    if cone is None or epochs is None:
        return 0.0
    star = cone.target
    ref = star["ref_epoch"]
    if not s.finite(ref):
        return 0.0
    span = max(abs(epoch - ref) for epoch in epochs)
    return blend.motion_bound(star, ref, span) or 0.0


def routing_caps(routes, positions, fields, epochs, radius):
    margins = defaultdict(float)
    for sid, cone in fields.items():
        if sid in positions:
            pos = positions[sid]
            margins[pos] = max(margins[pos], motion_margin(cone, epochs))
    return [(ra, dec, max(MARGIN_ARCSEC, radius) + margins[ra, dec]) for ra, dec in routes]


class LocalMatches:
    """Static broad search followed by detection-epoch spherical distances."""

    def __init__(self, positions, radius_arcsec, *, fields=None, epochs=None, resolved=False):
        self.ids = tuple(positions)
        self.static = xyz(*np.asarray(list(positions.values()), dtype=float).reshape(-1, 2).T)
        self.tree = cKDTree(self.static)
        self.fields = {} if fields is None else fields
        self.resolved = resolved
        self.radius_arcsec = radius_arcsec
        self.radius = chord(radius_arcsec)
        self.bounds = [chord(radius_arcsec + motion_margin(self.fields.get(sid), epochs)) for sid in self.ids]
        self.max_radius = max(self.bounds, default=self.radius)

    def prefilter(self, vector):
        return [i for i in self.tree.query_ball_point(vector, self.max_radius)
                if np.linalg.norm(vector - self.static[i]) <= self.bounds[i]]

    def matches(self, vector, epoch, members):
        matches = []
        for i in sorted(members):
            if np.linalg.norm(vector - self.static[i]) > self.bounds[i]:
                continue
            sid = self.ids[i]
            cone = self.fields.get(sid)
            direction = self.static[i]
            if epoch is not None and cone is not None:
                propagated, _ = blend.direction(cone.target, epoch)
                if propagated is not None:
                    direction = propagated
            if np.linalg.norm(vector - direction) <= self.radius:
                competitor = False
                if self.resolved and epoch is not None and cone is not None:
                    for neighbour in cone.neighbours:
                        other, _ = blend.direction(neighbour, epoch)
                        if other is not None and np.linalg.norm(vector - other) <= self.radius:
                            competitor = True
                            break
                matches.append((sid, competitor, blend.separation(direction, vector)))
        return [(sid, competitor or len(matches) > 1, separation) for sid, competitor, separation in matches]

    def matches_span(self, vector, span, members):
        """Associate a static template position against moving sources over a curve's span."""
        start, stop = span
        matches = []
        for i in sorted(members):
            sid = self.ids[i]
            cone = self.fields.get(sid)
            distance = (closest_separation(cone.target, vector, start, stop) if cone is not None
                        else None)
            if distance is None:
                distance = blend.separation(self.static[i], vector)
            if distance > self.radius_arcsec:
                continue
            competitor = False
            if self.resolved and cone is not None:
                for neighbour in cone.neighbours:
                    other = closest_separation(neighbour, vector, start, stop)
                    if other is not None and other <= self.radius_arcsec:
                        competitor = True
                        break
            matches.append((sid, competitor, distance))
        return [(sid, competitor or len(matches) > 1, distance) for sid, competitor, distance in matches]

    def at(self, ra, dec, epoch):
        vector = xyz([ra], [dec])[0]
        return self.matches(vector, epoch, self.prefilter(vector))

    def rows(self, batch, ra="ra", dec="dec", *, epoch=None):
        lon = batch[ra].to_numpy(zero_copy_only=False)
        lat = batch[dec].to_numpy(zero_copy_only=False)
        valid = np.flatnonzero(np.isfinite(lon) & np.isfinite(lat) & (lon >= 0) & (lon < 360) & (abs(lat) <= 90))
        if not len(valid) or not self.ids:
            return
        vectors = xyz(lon[valid], lat[valid])
        groups = self.tree.query_ball_point(vectors, self.max_radius)
        selected = [(int(ix), vector, members) for ix, vector, members in zip(valid, vectors, groups, strict=True)
                    if len(members)]
        if selected:
            records = batch.take([ix for ix, _, _ in selected]).to_pylist()
            for row, (_, vector, members) in zip(records, selected, strict=True):
                year = None if epoch is None else epoch(row)
                for sid, ambiguous, _ in self.matches(vector, year, members):
                    yield sid, row, ambiguous


def closest_separation(row, vector, start, stop):
    """Closest angular approach on the arc of a normalized linear proper-motion track."""
    first, _ = blend.direction(row, start)
    if first is None:
        return None
    last, _ = blend.direction(row, stop)
    axis = np.cross(first, last - first)
    norm = np.linalg.norm(axis)
    if norm:
        axis /= norm
        if np.cross(first, vector) @ axis >= 0 and np.cross(vector, last) @ axis >= 0:
            normal = float(vector @ axis)
            projected = vector - normal * axis
            if np.linalg.norm(projected) > 0:
                return blend.separation(vector, projected)
    return min(blend.separation(vector, first), blend.separation(vector, last))


def object_id(value):
    if isinstance(value, str) and s.text(value):
        return value
    if isinstance(value, (int, np.integer)) and not isinstance(value, bool):
        return str(value)
    raise ValueError("Survey identifiers must not pass through floating point")
