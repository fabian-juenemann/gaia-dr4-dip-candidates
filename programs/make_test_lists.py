"""Makes invented catalogue entries for the five invented stars, so that the large table, the guide and the correction can be tried.

python make_test_lists.py OUT_FOLDER
In the release these files hold the entries of real catalogues and are private. Here every entry is made up: no catalogue has
these stars, and no other team wrote about them. The file names and the column names are those of the release, INPUT.md explains
them. Only the columns that the programs read are written.
"""
import csv, hashlib, json, sys
from pathlib import Path

NAMES = {n: f"TEST-{n}" for n in range(1, 6)}
GAIA = {n: str(1000 + n) for n in NAMES}      # much shorter than a real Gaia number. All lie in the same tiny piece of the sky


def star(n, **new):
    """One row of the list table. Everything not named is empty: in no list."""
    row = dict.fromkeys("listed_classes listed_periods_d unvetted_lists near near_or_open_lists pub_best pub_sources pub_says ph_period_check eb_period_d "
                        "orbit_period_d gaia_dr4_tables triage_known_tags ev_t_first_marked".split(), "")
    return dict(tkey=NAMES[n], source_id=GAIA[n], match_class="0", layer="NONE", in_1914="1", pub_exact_number="0", pub_official_microlensing="0",
                gaia_multiple_star_entry="0") | row | new


def score(n, **new):
    """One row of the ranking made before any analysis: what the marked Gaia visits and the other telescopes show."""
    row = dict.fromkeys("risk_reason gate_reason signs_text simultaneous repeats repeats_strong phase signs period_source own_period c_secured routes cross_sources "
                        "notes sharp".split(), "")
    return dict(tkey=NAMES[n], side="dip", evidence_gaia="0", colour="True", n_further="0", source="no outside signal", any_own="False", size_step="1", nights="300",
                sees="asassn ztf", surveys="asassn ztf tess") | row | new


def label(n, a, b, **new):
    """One row of table 16 of release 1.0: what two AI readers said about the picture of the Gaia curve."""
    row = dict.fromkeys("reader_a_feature reader_a_reason reader_b_feature reader_b_reason pixel_audit_verdict".split(), "")
    return dict(source_id=GAIA[n], reader_a_verdict=a, reader_b_verdict=b, novelty_status="unmatched_all_checked", in_shortlist="0") | row | new


def recheck(n, **new):
    """One row of the program check of release 1.0."""
    row = dict.fromkeys("label_problem proposed_wording missing_check check_first_reason credit_to all_lists_today".split(), "")
    return {"star": n, "class": "stays"} | row | new


TEAM = ["number", "mark", "source", "date", "what_it_says", "note", "other_sources"]
FILES = {      # name: (delimiter, columns when there is no row, rows)
    "star_numbers.csv": (";", None, [dict(number=n, key=k) for n, k in NAMES.items()]),
    "stars46337_v2.csv": (",", None, [
        star(1, match_class="E", layer="VET", listed_classes="VSX=E:EA | Gaia DR4 EB=E:EB", listed_periods_d="VSX=4.1837 | Gaia DR4 EB=4.1838", eb_period_d="4.1838"),
        star(2),
        star(3, match_class="C", layer="WEAK", unvetted_lists="ZTF suspected=C:BY"),
        star(4),
        star(5, match_class="E", layer="VET", listed_classes="VSX=E:EA | Gaia DR4 EB=E:EB", listed_periods_d="VSX=3.7 | Gaia DR4 EB=5.1", eb_period_d="5.1",
             ph_period_check="different")]),
    "payoff_v7.csv": (",", None, [      # TEST-3 has no marked Gaia visit, so it has no row
        score(1, payoff="6", size="0.242", n_valid="13", evidence_gaia="3", size_step="3", phase="inside", repeats="asassn ztf", repeats_strong="asassn ztf",
              cross_sources="asassn ztf", n_further="40", source="secured", signs_text="many repeats"),
        score(2, payoff="8", size="0.179", n_valid="5", evidence_gaia="3", size_step="3", signs_text="deep and long"),
        score(4, payoff="1", size="0.21", n_valid="0", colour="False", size_step="3", gate_reason="no accepted visit"),
        score(5, payoff="2", size="0.0063", n_valid="1", evidence_gaia="1", signs_text="two lists differ")]),
    "15_runlist_classes_v1.csv": (",", None, [dict(source_id=GAIA[n], candidate_class="TEST") for n in NAMES]),
    "basics.csv": (",", None, [dict(star=n, source_id=GAIA[n], ra=f"45.00{n}", dec="0.009", ref_epoch="2017.5", phot_g_mean_mag=g, bp_rp=c)
                               for n, g, c in ((1, "13.6", "0.75"), (2, "13.9", "1.02"), (3, "13.2", "1.25"), (4, "14.1", "0.84"), (5, "13.8", "0.78"))]),
    "others/neighbour19.csv": (";", ["rank", "class_version_1", "class_final"], []),
    "others/reported_five_papers_v1.csv": (",", ["number", "mark", "paper", "what_it_says"], []),
    "others/reported_elsewhere_v6_final.csv": (",", TEAM, [dict(zip(TEAM, (2, "STAY", "Invented Team A", "2026-12-01", "names the star in a long list", "", "")))]),
    **{f"others/{name}.csv": (",", TEAM, []) for name in ("reported_finished_v3", "reported_elsewhere_v5_final2", "reported_elsewhere_v4")},
    "16_two_family_review_1914_v1.csv": (",", None, [
        label(1, "worth_closer_look", "worth_closer_look"),
        label(2, "worth_closer_look", "unclear", in_shortlist="1"),
        label(3, "artefact_or_noise", "artefact_or_noise"),
        label(4, "worth_closer_look", "worth_closer_look", in_shortlist="1"),
        label(5, "ordinary_known_type", "unclear", reader_a_feature="one low point", reader_a_reason="may be an eclipse", novelty_status="matched_known_or_published")]),
    "recheck_1914_v1.csv": (";", None, [
        recheck(1, all_lists_today="VSX (eclipsing or transiting)"), recheck(2), recheck(3), recheck(4), recheck(5, all_lists_today="VSX (eclipsing or transiting)")])}
HASHED = ("16_two_family_review_1914_v1.csv", "recheck_1914_v1.csv", "star_numbers.csv", "stars46337_v2.csv")      # what build_correction.py checks


def main(out):
    (out / "others").mkdir(parents=True)
    for name, (delimiter, columns, rows) in FILES.items():
        with open(out / name, "w", encoding="utf-8", newline="") as h:
            w = csv.DictWriter(h, columns or list(rows[0]), delimiter=delimiter, lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    (out / "neighbours.jsonl").write_text("".join(json.dumps(dict(star=n, known=True, near=[])) + "\n" for n in NAMES), encoding="utf-8")      # no neighbours, as in the star files
    (out / "provenance.jsonl").write_text("", encoding="utf-8")      # no AI model wrote reports on these stars as an answer to our task
    (out / "SHA256SUMS").write_text("".join(f"{hashlib.sha256((out / x).read_bytes()).hexdigest()}  {x}\n" for x in HASHED), encoding="utf-8")
    print("invented lists for 5 stars in", out)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(Path(sys.argv[1]))
