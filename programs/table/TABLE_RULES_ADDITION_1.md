# Addition 1 to TABLE_RULES.md

TABLE_RULES.md stays as it was hashed. This page corrects one statement of fact in its section 4. It was written after the first trial table was built, so its counts were known (274 of 18,585 stars `cannot be decided`).

**What was wrong.** Section 4 says that some neighbours have "no Gaia brightness". They have no mean G flux in the stored field table, but every one of them has a G magnitude there: 24,616 neighbours of 7,618 of the 18,585 stars. Where flux and magnitude both exist (1,861,032 neighbours) they agree within 0.000002 mag. For the 25 of these neighbours that release 1.0 also names, its magnitudes are the same.

**What does not change.** The answer in `neighbour_check`. Rule NEIGHBOUR19 works with mean fluxes and says that a neighbour without a flux counts as bright enough. Using the magnitudes would change the rule in our favour after results were seen. That needs a decision of its own, so the table only says in `neighbour_check_reason` what the magnitudes would give, and `stars_v2.json` counts it under `neighbours_by_magnitude`.

**What changes.** Only facts and wording: `neighbours_without_brightness` is now called `neighbours_without_flux`. The columns that describe the nearest bright and the strongest neighbour use the G magnitude where the flux is missing. Distances are kept to a millionth of an arcsecond, because three neighbours just beyond 5 arcseconds had been counted as inside after rounding.
