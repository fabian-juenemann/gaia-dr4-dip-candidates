# Old archives test: addition 1 to the rule

Written on 23 December 2026 after the first answers for star 50 (catalogue list, column names, share of
flags, median magnitude) and after the first run on invented light curves. No light curve had been
looked at over time and the search had not been run on any real star.

1. File format: the columns come as lower case words with underscores. Plate quality is not part of the
   light curve. Plates with a colour filter are recognised by the series only: dny, dnr, dsy, dsr are
   dropped. Grating, spectrum and trailed plates cannot be recognised beyond the flags.
2. Comparison stars: bright stars have fewer than 5 good ones within 600 or 1800 arcsec. The search
   goes on to 3400 arcsec (the archive refuses 3600), in the ATLAS list to 1200 (size of the answer). Still one position, ours.
3. Star 50 has no magnitude in the APASS list of DASCH, so every point carries the default flag bit 16
   and is dropped. When the APASS list has no magnitude for our star, the ATLAS list of the same archive
   is asked once instead.
4. Point 3 is made stricter: each side needs at least 5 nights, and the window must differ from the
   median of each side by at least half of E and by at least 3 times the error of this difference.
   Reason: in 2 of 20 invented slow trends the old wording gave a false hit, from sides with few nights.
5. Invented light curves: an injected event of 0.25 mag or more must be found in at least 80 percent, a
   weaker one in at least 50 percent, and no quiet, shared or trend set may give more than 1 false hit
   in 20. How well a real star can show its event is measured star by star with the visible share.
6. ASAS-3 comparison stars are looked for within 900, then 1800, then 3400 arcsec, in the same way.
