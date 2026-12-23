"""Invents what the follow-up checks need for the five invented stars: velocities from Gaia, the result of the neighbour check,
and a list of public spectra.

python make_test_follow_up.py OUT_FOLDER
Every velocity comes from a formula and a fixed random seed. The velocities were made up to try the programs. They were not made to fit
the light of the stars: a quiet star can have two sets of lines here. The neighbours and the spectra are made up as well, the star files
know no neighbour and nobody took a spectrum.
What was put in stands in truth_velocities.csv. The file names and the column names are those of the release, INPUT.md explains them.

TEST-1  a round orbit that crosses its mean velocity at the time of the dimming
TEST-2  too few usable visits
TEST-3  an oval orbit
TEST-4  no movement
TEST-5  two sets of lines: two stars shine
"""
import csv, math, sys
from pathlib import Path
import numpy as np

ZERO = 2455197.5            # Gaia counts its days from here
FIRST, DAYS = 1803.0, 1900.0      # first Gaia visit of the invented stars, and how long they were observed
# period in days, time of a dimming in the same count, half amplitude in km/s, shape (0 is round), direction of the oval in degrees
ORBITS = {1: (4.1837, 2104.2, 35.0, 0.0, 0.0), 3: (11.42, 2203.0, 28.0, 0.5, 0.0)}
VISITS = {1: 34, 2: 6, 3: 40, 4: 28, 5: 12}
MEAN = {1: 12.0, 2: -31.0, 3: 5.0, 4: 48.0, 5: -7.0}
SINGLE = "star transit_id obs_time_rv radial_velocity radial_velocity_error rv_validity_flag rv_outlier_condition".split()
DOUBLE = ("star transit_id obs_time_rv radial_velocity_primary radial_velocity_primary_error rv_validity_flag_primary "
          "radial_velocity_secondary radial_velocity_secondary_error rv_validity_flag_secondary").split()


def orbit(t, period, dimming, size, shape, direction):
    """Velocity of a star on an orbit with a steady period. At the time of the dimming one star stands in front of the other."""
    w = math.radians(direction)
    def mean_angle(true):
        e = 2 * math.atan(math.sqrt((1 - shape) / (1 + shape)) * math.tan(true / 2))
        return e - shape * math.sin(e)
    m = (math.tau * (t - dimming) / period + mean_angle(math.pi / 2 - w)) % math.tau
    low, high = 0.0, math.tau                   # halve the interval until Kepler's equation is solved
    for _ in range(60):
        e = (low + high) / 2
        low, high = (e, high) if e - shape * math.sin(e) < m else (low, e)
    true = 2 * math.atan2(math.sqrt(1 + shape) * math.sin(e / 2), math.sqrt(1 - shape) * math.cos(e / 2))
    return size * (math.cos(true + w) + shape * math.cos(w))


def velocities():
    """Rows for the table of stars with one set of lines, and for the table of stars with two."""
    single, double = [], []
    for n in VISITS:
        rng = np.random.default_rng([23, n])
        for i, t in enumerate(np.sort(rng.uniform(FIRST, FIRST + DAYS, VISITS[n]))):
            error = rng.uniform(1.0, 2.5)
            v = MEAN[n] + (orbit(t, *ORBITS[n]) if n in ORBITS else 0.0) + rng.normal(0, error)
            single.append([n, f"{n}{i:03d}", f"{t:.6f}", f"{v:.3f}", f"{error:.3f}", "True", "0"])
            if n == 5:
                move = 40 * math.sin(math.tau * t / 21.7)
                double.append([n, f"{n}{i:03d}", f"{t:.6f}", f"{MEAN[n] + move:.3f}", f"{error:.3f}", "True", f"{MEAN[n] - 1.1 * move:.3f}", f"{1.2 * error:.3f}", "True"])
        single.append([n, f"{n}900", f"{FIRST + DAYS + 5:.6f}", "400.000", "1.000", "False", "0"])      # Gaia calls this one not valid
        single.append([n, f"{n}901", f"{FIRST + DAYS + 6:.6f}", "-400.000", "1.000", "True", "1"])      # and this one an outlier
    return single, double


NEAR = "star result reason neighbours_possible neighbours_constant neighbours_open ground_mixing result_with_magnitudes".split()
NO, THIS, OTHER, OPEN = "no listed neighbour can do it", "this star", "a neighbour is the likely source", "cannot be decided"
NEIGHBOURS = [
    (1, THIS, "2 neighbours have enough light: 1 too far for their light to reach the window, 1 constant in the same passage", 1, 1, 0, "ASAS-SN yes, TESS yes", THIS),
    (2, NO, "all 3 listed neighbours are too faint", 0, 0, 0, "ASAS-SN no, TESS no", NO),
    (3, OPEN, "1 without a brightness", 1, 0, 1, "ASAS-SN unknown, TESS unknown", THIS),
    (4, NO, "Gaia lists no neighbour within 45 arcsec", 0, 0, 0, "ASAS-SN no, TESS no", NO),
    (5, OTHER, "1 neighbour(s) changed by enough in the same passage", 1, 0, 0, "ASAS-SN yes, TESS yes", OTHER)]

# star, survey, distance, signal to noise of GALAH and of LAMOST, and what the program of LAMOST says: kind, type, redshift
SPECTRA = [(1, "LAMOST DR11 v2.0", 0.12, "", "41.20", "STAR", "F9", "0.0001"), (1, "LAMOST DR11 v2.0", 0.12, "", "55.31", "STAR", "F9", "0.0001"), (1, "GALAH DR4", 0.08, "63.5", "", "", "", ""),
           (4, "LAMOST DR11 v2.0", 0.33, "", "-9999.0", "QSO", "Non", "1.7312")]      # no usable signal to noise, and called a quasar: the table then takes out the values of a star


def write(path, columns, rows):
    with open(path, "w", encoding="utf-8", newline="") as h:
        w = csv.writer(h, lineterminator="\n")
        w.writerow(columns)
        w.writerows(rows)


def main(out):
    out.mkdir(parents=True)
    single, double = velocities()
    write(out / "RvsEpochParametersSingle.csv", SINGLE, single)
    write(out / "RvsEpochParametersDouble.csv", DOUBLE, double)
    write(out / "neighbours_all.csv", NEAR, NEIGHBOURS)
    write(out / "spectra.csv", "star survey distance_arcsec snr_px_ccd3 snrr class subclass z".split(), SPECTRA)
    write(out / "truth_velocities.csv", ["star", "period_d", "dimming_bjd_tdb", "half_amplitude_km_s", "shape", "direction_deg"], [[n, x[0], ZERO + x[1], *x[2:]] for n, x in ORBITS.items()])
    print(len(single), "velocities, the neighbour results and", len(SPECTRA), "spectra of", len(NEIGHBOURS), "invented stars in", out)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(Path(sys.argv[1]))
