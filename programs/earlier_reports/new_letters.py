"""Letters and levels with the earlier reports of others.   REPORT_RULE.md, points 7 to 9.

python earlier_reports/new_letters.py STARS.csv EARLIER_REPORTS.csv NOVELTY_FOLDER FORMS_FOLDER NEIGHBOURS_ALL.csv OUT.csv

The two rules of release 2.0, table/novelty.py and table/build_levels.py, are used unchanged. Only their input grows.
NOVELTY_FOLDER holds novelty_findings.csv, novelty_lists.csv and novelty_reports.csv, which table/build_table.py writes.
"""
import collections, csv, json, sys, tempfile
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parent.parent / "table")]
import build_levels, novelty      # noqa: E402
from first_reports import before, read      # noqa: E402


def entry(r):
    """One earlier report as a line of the list input: star, name, version, class, period, weak."""
    name, day = f"{r['who']} ({r['work']})".replace('"', ""), r["day_utc"][:10]
    if "arcsec away" in r["what_they_said"] or "false planet signal" in r["what_they_said"]:      # point 8: a star close by says too little about this one
        return [r["star"], name, day, "", "", "no"]
    if r["kind"] != "own finding":
        return [r["star"], name, day, "", "", "yes"]
    return [r["star"], name, day, "ECL" if "eclips" in r["what_they_said"] else "OTHER", r["period_d"], "no"]


def main(stars, reports, folder, forms, neighbours, out):
    S = {r["star"]: r for r in read(stars) if r["examined"] == "yes" and (Path(forms) / f"{int(r['star']):05d}.json").exists()}
    near, add = {r["star"]: r for r in read(neighbours)}, [entry(r) for r in read(reports) if r["star"] in S and before(r)]
    with tempfile.TemporaryDirectory() as t:
        lists = Path(t) / "lists.csv"
        with open(lists, "w", encoding="utf-8", newline="") as h:
            h.write((Path(folder) / "novelty_lists.csv").read_text(encoding="utf-8").rstrip("\n") + "\n")
            csv.writer(h, delimiter=";", lineterminator="\n").writerows(add)
        answers, _ = novelty.run(Path(folder) / "novelty_findings.csv", lists, Path(folder) / "novelty_reports.csv", Path(t) / "answers.csv", print_counts=False)
    moves, answer = collections.Counter(), {x["star"]: x for x in answers}
    with open(out, "w", encoding="utf-8", newline="") as h:
        w = csv.writer(h, lineterminator="\n")
        w.writerow("star novelty_2_0 novelty level_2_0 level note".split())
        for n, s in S.items():
            form, letter = json.loads((Path(forms) / f"{int(n):05d}.json").read_text(encoding="utf-8"))["fields"], answer[n]["answer_letter"]
            level, note = build_levels.level({**s, "novelty": letter}, form, near.get(n))[0], answer[n]["note"]
            old_letter, old_level = s.get("novelty_2_0") or s["novelty"], int(s.get("level_2_0") or s["level"])
            if old_letter in "CDE" and letter in "AB" or level < old_level:      # point 9: a report of others never lifts a star
                letter, level, note = old_letter, old_level, "stays as published, a report of others never lifts a star"
            w.writerow([n, old_letter, letter, old_level, level, note])
            moves[old_letter + letter] += 1
    print("letters", ", ".join(f"{a} to {b} {n}" for (a, b), n in sorted(moves.items()) if a != b) or "unchanged", "| stars", len(S))


if __name__ == "__main__":
    sys.exit(__doc__) if len(sys.argv) != 7 else main(*sys.argv[1:])
