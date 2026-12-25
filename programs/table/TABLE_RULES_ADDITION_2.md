# Addition 2 to TABLE_RULES.md

Ordered by the leading AI model on 23 December 2026, after the first builds of the table. TABLE_RULES.md and addition 1 stay as they were hashed.

1. **Neighbour check with magnitudes.** New column `neighbour_check_with_magnitudes`: the same step 0, but a neighbour with a G magnitude and no mean flux gets its light from the magnitude. Known before writing: 269 of the 274 stars `cannot be decided` become `no listed neighbour can do it`, 2 become `cannot be excluded`, 3 are among the 19 fully checked stars. `neighbour_check` keeps the frozen result, and only that one is used for new or known. The 19 stars keep the class of their full check in both columns.
2. **Second recalculation without TESS**, for dimmings longer than one day, because slow changes are removed from the TESS data and TESS can then outvote Gaia. Columns `recheck_without_tess_result` and `recheck_without_tess_period_d`. It never replaces a `recalc_` value and has no influence on the forecast or on new or known. It counts under the same condition as the first one: made with the numbers that stand in the form now. A result that used TESS stops the program.
3. **Model distances above 50,000 parsec.** The distance stays, with a warning in `missing_reason`. Radius and luminosity of these stars stay empty. Known before writing: 95 stars, the largest value is 99,978 parsec.
4. **Note of `novelty.py`.** Classes that all mean eclipsing (E, EA, EB, EW, EC, ED, ESD, ECL) count as one in the note `lists disagree`. The answers A to E do not change.
