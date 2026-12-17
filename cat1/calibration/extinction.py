"""Build the Wang & Chen (2019) Eq. 9 extinction input for ZTF-only KA."""

if __name__ == "__main__":
    from cat1.calibration.extinction import main

    raise SystemExit(main())

import argparse
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path

from .plan import json_object

SOURCE = "Wang & Chen 2019 Eq. 9"
REFERENCE = "Wang & Chen (2019), ApJ 877, 116, doi:10.3847/1538-4357/ab1c61"
DOMAIN = (0.3, 1.0)
COEFFICIENTS = (1.0, 0.7499, -0.1086, -0.08909, 0.02905, 0.01069, 0.001707, -0.001002)
PROPOSED = "proposed by the harness author, needs owner approval"
PIVOT_ASSET = Path(__file__).resolve().parents[1] / "data" / "ka_eq9_pivots.json"


def eq9(wavelength_um):
    """Return A_lambda / A_V. Neither boundary nor an IR extrapolation is valid."""
    if type(wavelength_um) not in (int, float) or not DOMAIN[0] < wavelength_um < DOMAIN[1]:
        raise ValueError("Wavelength outside Wang & Chen Eq. 9 domain (0.3 < lambda < 1.0 micron)")
    with localcontext() as ctx:
        ctx.prec = 40
        y = 1 / Decimal(str(wavelength_um)) - Decimal("1.82")
        # Horner form also works at Y = 0 without Decimal's undefined 0**0.
        value = Decimal(0)
        for coefficient in reversed(COEFFICIENTS):
            value = value * y + Decimal(str(coefficient))
    return float(value)


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def curve():
    raw = PIVOT_ASSET.read_bytes()
    bands = json_object(raw)["bands"]
    gaia = bands["gaia:G"]["wavelength_um"]
    wavelengths = {key: value["wavelength_um"] for key, value in bands.items() if key != "gaia:G"}
    # Exact knots at all the band proxies used by the matcher. No unrelated sampling grid.
    result = dict(source=SOURCE, reference=REFERENCE, equation=9, domain_um=list(DOMAIN),
                  domain_bounds="exclusive", y="1/lambda_um - 1.82", coefficients=list(COEFFICIENTS),
                  normalization="A_lambda / A_V",
                  gaia_g_wavelength_um=gaia, band_wavelength_um=wavelengths,
                  samples=[[w, eq9(w)] for w in sorted({gaia, *wavelengths.values()})],
                  wavelength_basis_status=f"PROPOSED ({PROPOSED})",
                  wavelength_basis="Use the exact source pivots in cat1/data/ka_eq9_pivots.json. "
                  "These are SED-independent proxies, not Eq. 8 red-clump effective wavelengths.",
                  pivot_asset_sha256=hashlib.sha256(raw).hexdigest(),
                  band_references=bands)
    return dict(result, sha256=hashlib.sha256(canonical(result)).hexdigest())


def read_curve(raw):
    value = json_object(raw)
    if canonical(value) != canonical(curve()):
        raise ValueError("KA requires the checksummed Wang & Chen Eq. 9 Gaia DR4 G and ZTF g/r/i curve")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("."))
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.output_dir)
    body = canonical(curve())
    with (args.output_dir / "ka_extinction_curve.json").open("xb") as stream:
        stream.write(body)
    print(hashlib.sha256(body).hexdigest())
    return 0
