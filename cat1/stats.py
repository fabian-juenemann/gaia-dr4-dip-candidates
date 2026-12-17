"""Pure standard-library statistical helpers shared across pipeline stages."""

import math
from numbers import Integral, Real
from statistics import NormalDist


# Rule 28: two-sided 95% Wilson score interval (Brown, Cai & DasGupta 2001,
# Statistical Science 16(2), Sect. 3.1.1 eq. (4); frozen plan owner decision 11).
CONFIDENCE_LEVEL = 0.95
Z95 = NormalDist().inv_cdf((1 + CONFIDENCE_LEVEL) / 2)


def wilson(successes, size, z=Z95):
    """Two-sided Wilson score interval (Brown, Cai & DasGupta 2001, Sect. 3.1.1 eq. 4)."""
    if (isinstance(successes, bool) or not isinstance(successes, Integral)
            or isinstance(size, bool) or not isinstance(size, Integral)):
        raise ValueError("Wilson counts must be integral values (excluding bool).")
    successes, size = int(successes), int(size)
    if size < 0 or not 0 <= successes <= size:
        raise ValueError("Wilson counts must satisfy 0 <= successes <= size and size >= 0.")
    if isinstance(z, bool) or not isinstance(z, Real) or not math.isfinite(z) or z < 0:
        raise ValueError("Wilson z must be a finite real number >= 0.")
    if size == 0:
        return None, None
    proportion = successes / size
    z = float(z)
    if z == 0.0:
        return proportion, proportion
    z2 = z * z
    denominator = 1.0 + z2 / size
    center = (proportion + z2 / (2.0 * size)) / denominator
    radius = z * math.sqrt(proportion * (1.0 - proportion) / size + z2 / (4.0 * size * size)) / denominator
    return (0.0 if successes == 0 else max(0.0, center - radius),
            1.0 if successes == size else min(1.0, center + radius))
