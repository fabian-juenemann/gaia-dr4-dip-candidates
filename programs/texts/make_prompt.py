"""Makes the complete question for an AI model out of checked forms and the table. Sends nothing.

python texts/make_prompt.py PROMPT.txt FORMS TABLE.csv OUT.txt [--reports FOLDER] [--stars N [N ...]]
PROMPT.txt is plain_prompt.txt, contradict_prompt.txt or marks_prompt.txt. FORMS holds NNNNN.json, TABLE.csv is stars_v2.csv.
Each star becomes one line with the short form and the results of our own programs. contradict_prompt.txt also needs --reports.
For the release we asked about 25 stars at a time. Without --stars all stars with a form are taken.
Give OUT.txt to a model without any tools. Its answer is one JSON array. Save it with one object per line for the checks.
"""
import argparse, csv, json, re
from pathlib import Path

FROM_TABLE = {"novelty": "new_or_known", "novelty_reason": "new_or_known_reason", "recalc_result": "own_recalculation", "recalc_reason": "own_recalculation_reason"}


def entry(n, form, row):
    f, text = form["fields"], lambda b: b["text"] if b else None
    e = {"star": str(n), "finding": f["finding"], "kind": f["kind"], "extras": f["extras"], "best_cause": text(f["cause_first"]), "other_cause": text(f["cause_second"]),
         "how_sure": (f["confidence"] or {}).get("level"), "weakest_point": text(f["weakest_point"]), "surveys": f["surveys"],
         "numbers": [" ".join(x for x in (y["name"], y["how"], y["value"], y["unit"]) if x) for y in f["numbers"] if not y["name"].endswith("_err")]}
    return e | {new: row[old] for old, new in FROM_TABLE.items() if row[old]}


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for x in ("prompt", "forms", "table", "out"):
        a.add_argument(x, type=Path)
    a.add_argument("--reports", type=Path), a.add_argument("--stars", type=int, nargs="+")
    a = a.parse_args()
    with open(a.table, encoding="utf-8", newline="") as h:
        rows = {int(r["star"]): r for r in csv.DictReader(h)}
    stars = a.stars or sorted(int(p.stem) for p in a.forms.glob("[0-9]*.json"))
    text = a.prompt.read_text(encoding="utf-8") + "\n"
    for n in stars:
        text += "\n" + json.dumps(entry(n, json.loads((a.forms / f"{n:05d}.json").read_text(encoding="utf-8")), rows[n]), ensure_ascii=False)
    for n in stars if a.reports else ():
        report = re.sub(r"\d{12,}", "#", (a.reports / f"{n:05d}.md").read_text(encoding="utf-8"))
        text += f"\n\n===== REPORT OF STAR {n} =====\n{report}\n===== END OF REPORT {n} ====="
    a.out.write_text(text + "\n", encoding="utf-8")
    print(f"question about {len(stars)} stars in {a.out}. Nothing was sent.")


if __name__ == "__main__":
    main()
