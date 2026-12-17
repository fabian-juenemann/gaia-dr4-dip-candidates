"""OGLE-IV OCVS classified variables from bulk ident.dat and tar archives."""

from collections import defaultdict
from dataclasses import dataclass, replace
from html.parser import HTMLParser
import math
from pathlib import PurePosixPath
import re
import tarfile
from tempfile import TemporaryFile

from astropy.coordinates import Angle
from astropy import units as u
import numpy as np

from .. import schema as s
from .base import SurveyPolicy
from .bulk import LocalMatches, MARGIN_ARCSEC, OGLE_HOST, julian_year, motion_margin, public_url, xyz
from .measure import AMBIGUOUS, BAD_VALUE, BulkSurvey, Sample

ROOT = "ogle/ogle4/OCVS"
ARCHIVES = {"phot_ogle4.tar.gz": "phot_ogle4", "phot.tar.gz": "phot"}
IDENT = re.compile(r"(\S+)\s+(.*?)\s*(\d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+([+-]\d{2}:\d{2}:\d{2}(?:\.\d+)?)(?:\s+(.*))?$")
OBJECT = re.compile(r"OGLE-[A-Za-z0-9+_-]+")
FIELD = re.compile(r"([A-Z]+[0-9]+)\.\d+\.\d+")
FIXED_PILOT = {
    "sparse": ("smc/acep", "phot.tar.gz"),
    "typical": ("lmc/cep", "phot.tar.gz"),
    "crowded": ("blg/dsct", "phot_ogle4.tar.gz"),
}
MAX_MEMBER = 8 * 1024**2
HJD_BOUNDS = (0, 20000)  # Existing native-input sanity bounds.
EPOCHS = tuple(julian_year(hjd, 2450000.0) for hjd in HJD_BOUNDS)


class DirectoryIndex(HTMLParser):
    """Only take simple child directory names from the public index."""

    def __init__(self):
        super().__init__()
        self.children = set()

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            href = dict(attrs).get("href")
            if href and re.fullmatch(r"[a-zA-Z0-9_-]+/", href):
                self.children.add(href[:-1])


@dataclass(frozen=True)
class Catalog:
    directory: str
    archive: str
    # Conservative union of enclosing sky discs from the pinned input inventory.
    # These are routing bounds, not detection or chip-level footprint evidence.
    bounds: tuple

    def __post_init__(self):
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)?", self.directory) or self.archive not in ARCHIVES:
            raise ValueError("Invalid OCVS catalogue partition")
        if not self.bounds or any(not s.position(ra, dec) or not s.positive(radius) or radius > 180
                                  for ra, dec, radius in self.bounds):
            raise ValueError("Each OCVS catalogue needs independently checked routing bounds")

    def url(self, filename):
        if filename not in ("ident.dat", self.archive):
            raise ValueError("Only OCVS bulk files may be fetched")
        return public_url(OGLE_HOST, f"{ROOT}/{self.directory}/{filename}")

    def overlaps(self, ra, dec, *, margin=MARGIN_ARCSEC):
        vector = xyz([ra], [dec])[0]
        for lon, lat, radius in self.bounds:
            delta = np.linalg.norm(vector - xyz([lon], [lat])[0])
            if delta <= 2 * math.sin(math.radians(min(180, radius + margin/3600))/2):
                return True
        return False


@dataclass(frozen=True)
class Ident:
    object_id: str
    subtype: str
    ra: float
    dec: float
    field: str | None


def ident_rows(data):
    seen = set()
    for line in data.decode("ascii").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        match = IDENT.fullmatch(line.strip())
        if match is None:
            raise ValueError("Unexpected OCVS ident.dat row layout")
        obj, subtype, ra, dec, tail = match.groups()
        if not OBJECT.fullmatch(obj) or obj in seen:
            raise ValueError("Invalid or duplicate OCVS variable ID")
        seen.add(obj)
        lon = float(Angle(ra, unit=u.hourangle).degree)
        lat = float(Angle(dec, unit=u.deg).degree)
        if not s.position(lon, lat):
            raise ValueError("Invalid OCVS variable position")
        # Published ident layouts put the OGLE-IV ID immediately after coordinates.
        first = (tail or "").strip().split(maxsplit=1)
        field = FIELD.fullmatch(first[0]) if first else None
        yield Ident(obj, subtype.strip(), lon, lat, field.group(1) if field else None)


def photometry(data, identity, directory, band, url, member, ambiguous):
    for i, line in enumerate(data.decode("ascii").splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        columns = line.split()
        if len(columns) != 3:
            raise ValueError("Unexpected OCVS photometry row layout")
        native_time, magnitude, error = map(float, columns)
        if not s.finite(native_time) or not HJD_BOUNDS[0] < native_time < HJD_BOUNDS[1]:
            raise ValueError("Unexpected OCVS heliocentric epoch")
        flags = AMBIGUOUS if ambiguous else 0
        if not (s.finite(magnitude) and 0 < magnitude < 35 and s.positive(error)):
            flags |= BAD_VALUE
        yield Sample(identity.field or directory, band, identity.object_id, f"{identity.object_id}:{band}:{i}",
                     native_time, magnitude, error, flags, url, directory,
                     "OCVS provides time, magnitude and error only", member)


class Ogle(BulkSurvey):
    survey, release = "ogle", "ogle-iv-ocvs"
    native_time_system, pixel_scale = "HJD - 2450000 (assumed UTC; archive scale unverified)", 0.2585
    radii = {"I": 2.0, "V": 2.0}
    radius_match_arcsec = 1.0
    classified_only = True
    policy = SurveyPolicy(same_time=False, timing_uncertainty_seconds=60.0, require_comparison=True,
                          shared_visit_baseline=True)
    visit_gap_days = 14.0
    photometry_id = "difference-image"
    timing_note = "OCVS HJD scale and exact midpoint not specified. Recurrence timing is provisional. No contemporaneous trial."

    def __init__(self, public, catalogs=(), *, work_dir=None):
        self.public = public
        self.work_dir = work_dir
        self.catalogs = tuple(catalogs)
        if len({c.directory for c in self.catalogs}) != len(self.catalogs):
            raise ValueError("Duplicate OCVS catalogue partition")

    @classmethod
    def from_request(cls, public, request, *, work_dir):
        cats = request.get("ogle_catalogs")
        if not isinstance(cats, list) or not cats:
            raise ValueError("OGLE staging requires a pinned catalogue and routing-bounds inventory")
        if any(not isinstance(c, dict) or not {"directory", "archive", "bounds"} <= c.keys()
               or not isinstance(c["directory"], str) or not isinstance(c["archive"], str)
               or not isinstance(c["bounds"], list)
               or any(not isinstance(bound, list) or len(bound) != 3 for bound in c["bounds"])
               for c in cats):
            raise ValueError("Invalid OGLE catalogue and routing-bounds inventory")
        return cls(public, [Catalog(c["directory"], c["archive"], tuple(c["bounds"])) for c in cats],
                   work_dir=work_dir)

    @classmethod
    def for_pilot(cls, public, *, work_dir):
        return cls(public, work_dir=work_dir)

    @staticmethod
    def limits(field, band):
        # Nominal deep-survey reference only, never a proof of OCVS sensitivity.
        if band == "I" and field.startswith(("LMC", "SMC")):
            return 13.0, 21.7
        if band == "I" and field.startswith("BLG"):
            return 12.0, 21.0
        if band == "I" and field.startswith("GD"):
            return 10.0, 19.0
        return None, None

    def identities(self, catalog):
        data, _ = self.public.read(catalog.url("ident.dat"), limit=300 * 1024**2)
        yield from ident_rows(data)

    def verified_directories(self):
        """Validate each selector locally before it can become a public URL."""
        indexes = {}
        for directory in sorted(cat.directory for cat in self.catalogs):
            parent = ROOT
            for label in directory.split("/"):
                if parent not in indexes:
                    data, _ = self.public.read(public_url(OGLE_HOST, parent + "/"), limit=2 * 1024**2)
                    index = DirectoryIndex()
                    index.feed(data.decode("utf-8", errors="replace"))
                    indexes[parent] = index.children
                if label not in indexes[parent]:
                    raise ValueError("Requested OCVS catalogue is absent from the public index")
                parent = f"{parent}/{label}"

    def curves(self, catalog, wanted, *, max_expanded=200 * 1024**3):
        if not wanted:
            return
        url = catalog.url(catalog.archive)
        prefix = ARCHIVES[catalog.archive]
        from cat1 import fetch_routed

        with (fetch_routed.private_workspace(prefix="ogle-", base=self.work_dir) as scratch,
              TemporaryFile(dir=scratch) as raw):
            self.public.download(url, raw, limit=self.public.max_bytes)
            raw.seek(0)
            total, seen = 0, set()
            with tarfile.open(fileobj=raw, mode="r|gz") as archive:
                for member in archive:
                    total += member.size + 512
                    if total > max_expanded:
                        raise ValueError("OCVS expanded archive exceeded the scan budget")
                    name = PurePosixPath(member.name)
                    if (name.is_absolute() or ".." in name.parts or not member.isfile() or len(name.parts) != 3
                            or name.parts[0] != prefix or name.parts[1] not in ("I", "V")
                            or name.suffix != ".dat" or name.stem not in wanted):
                        continue
                    key = name.parts[1], name.stem
                    if key in seen or member.size > MAX_MEMBER:
                        raise ValueError("Duplicate or overlarge selected OCVS member")
                    seen.add(key)
                    data = archive.extractfile(member).read(MAX_MEMBER + 1)
                    yield name.stem, key[0], url, member.name, data

    def acquire(self, positions, *, routing_positions=None, fields=None):
        found, associations, footprint = defaultdict(list), defaultdict(list), dict.fromkeys(positions, "unknown")
        fields = {} if fields is None else fields
        if positions:
            self.verified_directories()
        for cat in self.catalogs:
            subset = {sid: coords for sid, coords in positions.items()
                      if cat.overlaps(*coords, margin=MARGIN_ARCSEC + motion_margin(fields.get(sid), EPOCHS))}
            if not subset:
                continue
            matcher = LocalMatches(subset, self.radius_match_arcsec, fields=fields, epochs=EPOCHS, resolved=True)
            wanted, prefiltered, matched = {}, {}, {}
            source_url = cat.url("ident.dat")
            for identity in self.identities(cat):
                vector = xyz([identity.ra], [identity.dec])[0]
                members = matcher.prefilter(vector)
                if members:
                    wanted[identity.object_id] = identity
                    prefiltered[identity.object_id] = (vector, members)
            for obj, band, url, member, data in self.curves(cat, wanted):
                identity = wanted[obj]
                vector, members = prefiltered[obj]
                # The template position belongs to the whole curve. There is
                # no new astrometric measurement at each photometric epoch.
                rows = list(photometry(data, identity, cat.directory, band, url, member, False))
                if not rows:
                    continue
                start = min(row.native_time for row in rows)
                stop = max(row.native_time for row in rows)
                span = tuple(julian_year(t, 2450000.0) for t in (start, stop))
                for sid, ambiguous, separation in matcher.matches_span(vector, span, members):
                    found[sid].extend(rows)
                    footprint[sid] = "yes"
                    entry = matched.setdefault((sid, obj), dict(
                        object_id=obj, subtype=identity.subtype, field_id=identity.field,
                        catalogue=cat.directory, separation_arcsec=separation, source_url=source_url,
                        ambiguous=False,
                    ))
                    entry["ambiguous"] |= ambiguous
                    entry["separation_arcsec"] = min(entry["separation_arcsec"], separation)
            for (sid, _), entry in sorted(matched.items()):
                entry["photometry_supported"] = True
                associations[sid].append(entry)
            for obj, (vector, members) in prefiltered.items():
                identity = wanted[obj]
                for sid, _, separation in matcher.matches(vector, None, members):
                    if (sid, obj) not in matched:
                        # Keep a close catalog-only candidate as provisional, not as
                        # an unambiguous counterpart or evidence of photometric coverage.
                        associations[sid].append(dict(object_id=obj, subtype=identity.subtype, field_id=identity.field,
                                                       catalogue=cat.directory, separation_arcsec=separation,
                                                       source_url=source_url, ambiguous=True,
                                                       photometry_supported=False))
        # Preserve competing associations, but do not attribute any of their photometry.
        for sid, entries in associations.items():
            competing = len({a["object_id"] for a in entries}) > 1
            ambiguous_ids = {a["object_id"] for a in entries if competing or a["ambiguous"]}
            for entry in entries:
                entry["ambiguous"] = entry["object_id"] in ambiguous_ids
            if ambiguous_ids:
                found[sid] = [replace(row, flags=row.flags | AMBIGUOUS) if row.object_id in ambiguous_ids else row
                              for row in found[sid]]
        return found, footprint, associations
