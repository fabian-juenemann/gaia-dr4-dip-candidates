"""Parse self-contained VOTables. Never let Astropy see unresolved external input."""

from io import BytesIO
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET

from astropy.io import votable


def local_name(name):
    return name.rsplit("}", 1)[-1]


class _InlineTree(ET.TreeBuilder):
    def doctype(self, *_):
        raise ValueError("VOTable must not contain a DTD or external entities")

    def pi(self, *_):
        raise ValueError("VOTable must not contain XML processing instructions")

    def start(self, tag, attrib):
        element = local_name(tag)
        if tag.startswith("{http://www.w3.org/2001/XInclude}"):
            raise ValueError("VOTable must not contain XInclude")
        for key, value in attrib.items():
            name = local_name(key).lower()
            if element == "VOTABLE" and key in {
                "{http://www.w3.org/2001/XMLSchema-instance}schemaLocation",
                "{http://www.w3.org/2001/XMLSchema-instance}noNamespaceSchemaLocation",
            }:
                continue  # Passive schema metadata, never fetched.
            if element == "LINK" and key == "href":
                uri = urlsplit(value)
                if (uri.scheme in ("https", "http") and uri.hostname and uri.username is None
                        and not any(ord(char) <= 32 or ord(char) == 127 for char in value)):
                    continue  # Passive IVOA documentation link, never fetched.
            if name in {"href", "src", "schemalocation", "nonamespaceschemalocation"} or (
                    key == "{http://www.w3.org/XML/1998/namespace}base"):
                raise ValueError("External VOTable references are not accepted")
            if name == "ref" and not (value and all(c.isalnum() or c in "_.-" for c in value)):
                raise ValueError("VOTable ref must be a local identifier")
        if element.upper() in {"STREAM", "FITS", "PARQUET"}:
            raise ValueError("VOTable must use inline TABLEDATA, not STREAM, FITS or PARQUET")
        return super().start(tag, attrib)


def inspect(body):
    if not isinstance(body, bytes):
        raise TypeError("Expected raw inline VOTable bytes, not a path or URL")
    try:
        root = ET.fromstring(body, parser=ET.XMLParser(target=_InlineTree()))
    except ET.ParseError as exc:
        raise ValueError("Malformed VOTable XML") from exc
    if local_name(root.tag) != "VOTABLE":
        raise ValueError("TAP response is not a VOTable")
    return root


def parse(body, *, check=None, **options):
    """Optionally inspect status and table metadata before handing the same bytes to Astropy."""
    root = inspect(body)
    if check is not None:
        check(root)
    return votable.parse(BytesIO(body), **options)


def positions_upload(positions):
    """Emit the only permitted SIMBAD wire table, with opaque sequential keys."""
    root = ET.Element("VOTABLE", version="1.3", xmlns="http://www.ivoa.net/xml/VOTable/v1.3")
    table = ET.SubElement(ET.SubElement(root, "RESOURCE", type="results"), "TABLE")
    ET.SubElement(table, "FIELD", name="row_key", datatype="long")
    for field in ("ra", "dec"):
        ET.SubElement(table, "FIELD", name=field, datatype="double", unit="deg")
    data = ET.SubElement(ET.SubElement(table, "DATA"), "TABLEDATA")
    for key, (ra, dec) in enumerate(positions, 1):
        ra, dec = float(ra), float(dec)
        if not (0 <= ra < 360 and -90 <= dec <= 90):
            raise ValueError("Invalid SIMBAD short-list position")
        row = ET.SubElement(data, "TR")
        for value in (-key, ra, dec):
            ET.SubElement(row, "TD").text = str(value)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def require_positions_only(body):
    """Reject extra columns, metadata, keys or alternate encodings before sending."""
    root = inspect(body)
    positions = []
    for row in root.iter("{http://www.ivoa.net/xml/VOTable/v1.3}TR"):
        if len(row) != 3:
            raise ValueError("SIMBAD wire rows must contain an opaque key and positions only")
        positions.append(tuple(float(cell.text) for cell in row[1:]))
    if not positions or body != positions_upload(positions):
        raise ValueError("SIMBAD wire table must contain only opaque keys and positions")
