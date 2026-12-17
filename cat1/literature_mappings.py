"""Central literature vocabularies, identity rules (L4), and association logic."""

from collections import defaultdict
from dataclasses import dataclass
import math
import numbers

# Canonical source-audit outcomes (all verified clean against cat1/tables.py FORBIDDEN).
# Rule 28: KNOWN_VARIABLE, KNOWN_OBJECT_NOT_VARIABLE, NO_MATCH inherited before candidate
# cross-match (docs/PREREGISTRATION.md:266-274). Exactly three preregistered outcomes.
KNOWN_VARIABLE = "KNOWN_VARIABLE"
KNOWN_OBJECT_NOT_VARIABLE = "KNOWN_OBJECT_NOT_VARIABLE"
NO_MATCH = "NO_MATCH"
SOURCE_AUDIT_OUTCOMES = (
    KNOWN_VARIABLE,
    KNOWN_OBJECT_NOT_VARIABLE,
    NO_MATCH,
)

# Rule 28 (VSX variability flags 0, 1, 2, 3):
# Source: HEASARC AAVSO VSX catalog documentation (https://heasarc.gsfc.nasa.gov/W3Browse/all/aavsovsx.html),
# parameter Variability_Flag (opened 2026-12-07 audit R1/R9, re-verified 2026-12-08):
#   0 = "0 = Variable" (positive variability evidence in the 2026-12-05 DR4 novelty extension, PREREGISTRATION.md:529)
#   1 = "1 = Suspected variable." (descriptive note in source-level audit; non-positive in DR4 novelty extension)
#   2 = "2 = Constant or non-existent." (descriptive note in source-level audit; non-positive in DR4 novelty extension)
#   3 = "3 = Possible duplicate." (descriptive note in source-level audit; non-positive in DR4 novelty extension;
#        pinned VizieR B/vsx ReadMe and AAVSO manual p. 53 cross-check OPEN)
# Timing: flag-0 positive rule in cat1/novelty_dr4.py chosen before candidate cross-match
# (docs/PREREGISTRATION.md:528-529). The source-level audit (cat1/novelty.py) retains the preregistered
# "any VSX match" rule (docs/PREREGISTRATION.md:266) and reports raw flags and per-flag counts descriptively.
VSX_VALID_FLAGS = (0, 1, 2, 3)
VSX_FLAG_CATEGORIES = {
    0: "variable",
    1: "suspected",
    2: "constant_or_nonexistent",
    3: "possible_duplicate",
}
VSX_FLAG_REASONS = {
    0: None,
    1: "vsx_flag_1_suspected_variable",
    2: "vsx_flag_2_constant_or_nonexistent",
    3: "vsx_flag_3_possible_duplicate",
}

# Rule 28 (SIMBAD AVS variable-star short codes):
# Source: CDS AVS grouping, https://simbad.u-strasbg.fr/Pages/guide/otypes_desc.htx (read 2026-12-05,
# docs/PREREGISTRATION.md:266-269, chosen before candidate cross-match) and CDS otypedef 2026-12-07
# S20 ("* > V*", "* > V* > Ir*", "* > V* > Er*"). Includes Or* per preregistration.
SIMBAD_PREREG_AVS_TYPES = frozenset(
    "V* bC* Or* SX* gD* dS* RR* WV* Ce* cC* LP* Mi* RV* a2* RC* El* EB* BY* RS* CV* No* Ir* Er* Ro* Pu*".split()
)
SIMBAD_VARIABLE_TYPES = SIMBAD_PREREG_AVS_TYPES

# Rule 28 (SIMBAD young-star context codes, descriptive tagging only):
# Sources:
# - CDS otypedef (2026-12-07 advice Sect. 8 S20): "* > Y*O", "* > Y*O > TT*", "* > Y*O > Or*", "* > Y*O > Ae*".
# - Rimoldini et al. (2023) Sect. 3.1.1 (S6): "young stellar object (YSO), including dipper stars (DIP)".
# - Cody et al. (2014), arXiv:1401.6582, abstract (S15): "The largest category (>20%) are optical 'dippers'
#   having discrete fading events".
# - Gaia DR3 YSO validation, arXiv:2206.05796, abstract (S17): "We find that the upper limit of
#   contamination is 26.7%", "the completeness is at the percent level".
# Descriptive only: does not alter preregistered KNOWN_VARIABLE (which includes Or*) or KNOWN_OBJECT_NOT_VARIABLE.
SIMBAD_YSO_TYPES = frozenset(("Y*O", "TT*", "Or*", "Ae*"))

# Rule 28 (Published Gaia DR4 vari_classifier_result classifier_name allowlist, L4):
# Source: Gaia DR4 data model Sect. 25.19.4 (opened 2026-12-07 audit R7/R40; re-verified 2026-12-08 via
# Gaia DR4 vari_classifier_result documentation): "The one-versus-rest classifier (Ovr) is published for
# all sources." Imported by tools/count_known_variables.py as the single central allowlist.
# Timing: aligned after seeing DR4 data (fail-closed exact allowlist under AGENTS rule 16).
CLASSIFIER_NAMES = ("Ovr", "OvrCv", "Multiclass", "MulticlassCv")

# Rule 28 (Signed int64 Gaia ID bounds, L4):
# Source: Gaia DR4 source_id/transit_id 64-bit integer data type and Arrow pa.int64() (AGENTS.md Data traps;
# prevents IEEE-754 float64 53-bit rounding 9007199254740993 -> 9007199254740992.0). Structural invariant.
MAX_SIGNED_INT64 = (1 << 63) - 1

# ASCII whitespace characters for stripping SIMBAD tokens and checking nonblank IDs.
# Rule 28: no external scientific source; dated 2026-12-08 engineering rule (LIT_CENTRAL_DESIGN.md A.4).
_ASCII_WHITESPACE = " \t\n\r\x0b\x0c"

# Preregistration and candidate-token invariants (asserted at import time).
assert SIMBAD_VARIABLE_TYPES == SIMBAD_PREREG_AVS_TYPES
assert not any(tok.endswith("?") for tok in (SIMBAD_VARIABLE_TYPES | SIMBAD_YSO_TYPES))


@dataclass(frozen=True)
class SimbadTypeClassification:
    category: str
    is_variable: bool
    has_yso_context: bool
    notes: tuple[str, ...]
    tokens: tuple[str, ...]


def require_positive_int64(value, name="source_id"):
    """Validate a positive signed 64-bit integer ID without bool/float coercion (L4)."""
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError(f"{name} must be a positive signed int64, got {type(value).__name__}: {value!r}")
    ival = int(value)
    if not (0 < ival <= MAX_SIGNED_INT64):
        raise ValueError(f"{name} out of positive signed int64 range: {ival}")
    return ival


def validate_vsx_flag(value):
    """Validate a raw VSX variability flag in {0, 1, 2, 3}. Rejects None, bool, float, str, unlisted."""
    if value is None or isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError(f"Invalid VSX variability_flag: {value!r}")
    ival = int(value)
    if ival not in VSX_VALID_FLAGS:
        raise ValueError(f"Unlisted VSX variability_flag: {ival!r}")
    return ival


def classify_vsx_flag(value):
    """Return (category, is_variable, reason) for a validated VSX variability_flag."""
    flag = validate_vsx_flag(value)
    return VSX_FLAG_CATEGORIES[flag], flag == 0, VSX_FLAG_REASONS[flag]


def classify_simbad_types(main_type, other_types=None):
    """Classify SIMBAD main and pipe-separated other types under the preregistered AVS rule.

    Any token in SIMBAD_PREREG_AVS_TYPES (including Or*) yields is_variable=True.
    Young-star context tokens, blank main_type, and candidate ("?") tokens are recorded
    as descriptive notes only and never alter the preregistered status or denominator.
    """
    if main_type is not None and not isinstance(main_type, str):
        raise ValueError(f"SIMBAD main_type must be str or None, got {type(main_type).__name__}")
    if other_types is not None and not isinstance(other_types, str):
        raise ValueError(f"SIMBAD other_types must be str or None, got {type(other_types).__name__}")
    main = main_type.strip(_ASCII_WHITESPACE) if main_type is not None else ""
    others = [tok.strip(_ASCII_WHITESPACE) for tok in (other_types or "").split("|") if tok.strip(_ASCII_WHITESPACE)]
    tokens = tuple(([main] if main else []) + others)
    var_tokens = sorted({tok for tok in tokens if tok in SIMBAD_VARIABLE_TYPES})
    yso_tokens = sorted({tok for tok in tokens if tok in SIMBAD_YSO_TYPES})
    cand_tokens = sorted({tok for tok in tokens if tok.endswith("?")})
    notes = []
    if not main:
        notes.append("simbad_blank_main_type")
    for tok in yso_tokens:
        notes.append(f"simbad_yso_context:{tok}")
    for tok in cand_tokens:
        notes.append(f"simbad_candidate_or_uncertain_type:{tok}")
    is_var = bool(var_tokens)
    category = "variable" if is_var else "non_variable"
    return SimbadTypeClassification(category, is_var, bool(yso_tokens), tuple(notes), tokens)


def _typed_atom(value):
    if value is None:
        return ("none", None)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, numbers.Integral):
        return ("int", int(value))
    if isinstance(value, numbers.Real):
        fval = float(value)
        if not math.isfinite(fval):
            return ("nonfinite", repr(value))
        return ("float", fval)
    return (type(value).__name__, value)


def _attr_signature(values):
    return tuple(_typed_atom(v) for v in values)


def check_conflicting_repeats(rows, *, key_fn, attr_fn, label="counterpart"):
    """Fail closed if repeated rows with the same canonical key disagree on any key attribute (L4)."""
    seen = {}
    for row in rows:
        key = key_fn(row)
        sig = _attr_signature(attr_fn(row))
        if key in seen:
            if seen[key] != sig:
                raise ValueError(f"Conflicting duplicate counterpart record for {label}: {key}")
        else:
            seen[key] = sig


def resolve_positional_associations(
    rows,
    *,
    id_key="match_id",
    catalogue_key="catalogue",
    attr_keys=("variability_flag", "type", "other_types", "separation_arcsec"),
):
    """Check L4 conflicting repeats, collapse exact repeats, and compute bidirectional uniqueness.

    Rule 28 (Bidirectional uniqueness forward_count == 1 and reverse_count == 1):
    No primary source found (dated 2026-12-07 audit R12; sources tried: Mowlavi et al. 2023 Sect. 4.2,
    Stassun et al. 2019 Sect. 2.2). Chosen before candidate cross-match for cat1/novelty_dr4.py
    (docs/PREREGISTRATION.md:529-530, "Keep ambiguous coordinate associations but do not use them as a
    positive match"). In cat1/novelty.py and cat1/tables.py, forward_count, reverse_count and usable are
    reported as descriptive columns only and do not alter the preregistered source-level audit rules
    (docs/PREREGISTRATION.md:266-274).
    """
    deduped = []
    seen = {}
    for row in rows:
        sid = require_positive_int64(row["source_id"], "source_id")
        cat = row[catalogue_key]
        cid = row[id_key]
        if not isinstance(cid, str) or not cid.strip(_ASCII_WHITESPACE):
            raise ValueError(f"Blank or invalid canonical counterpart id for {cat}: {cid!r}")
        key = (cat, sid, cid)
        sig = _attr_signature(tuple(row.get(k) for k in attr_keys))
        if key in seen:
            if seen[key] != sig:
                raise ValueError(f"Conflicting duplicate counterpart record for {cat}: ({sid}, {cid})")
            continue
        seen[key] = sig
        deduped.append(dict(row, source_id=sid))

    forward = defaultdict(set)
    reverse = defaultdict(set)
    for row in deduped:
        cat, sid, cid = row[catalogue_key], row["source_id"], row[id_key]
        forward[cat, sid].add(cid)
        reverse[cat, cid].add(sid)

    resolved = []
    for row in deduped:
        cat, sid, cid = row[catalogue_key], row["source_id"], row[id_key]
        fwd = len(forward[cat, sid])
        rev = len(reverse[cat, cid])
        resolved.append(row | dict(forward_count=fwd, reverse_count=rev, usable=(fwd == 1 and rev == 1)))
    return resolved
