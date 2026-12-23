"""Checks the find cards of FIND_TASK.md against the reports.

python texts/check_finds.py CARDS REPORTS CONTRADICT.jsonl
CARDS holds one NNNNN.json per star, REPORTS the reports NNNNN.md, CONTRADICT.jsonl one answer to contradict_prompt.txt per line.
Every quote must stand in the report word for word, every number in the texts must follow from a quote or stand in the report.
A card may also have follow_up, a list of values from the checks after the report. They have no quote, so only their form is checked.
The exit code is 0 only without a fault.
"""
import json, re, sys
from pathlib import Path
KEYS = "star verdict verdict_reason headline ten_seconds thirty_seconds why_exciting what_speaks_against numbers picture objections_checked next_look headline_de ten_seconds_de".split()
LIMIT = {"headline": 9, "headline_de": 10, "ten_seconds": 30, "ten_seconds_de": 34, "thirty_seconds": 95, "why_exciting": 35, "what_speaks_against": 45, "picture": 40, "next_look": 25}
BAD = re.compile(r"discover|entdeck|proven|beweis|first ever|never seen|noch nie|unique|einzigartig|sensation|[\u2012-\u2015]|\d{12,}|\bJ\d{4,}", re.I)
plain = lambda t: re.sub(r"[\s*`]+", " ", t.replace("\u2212", "-"))
digits = lambda t: [x.replace(",", "") for x in re.findall(r"\d+(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?", t)]


def main(cards, reports, contradict):
    said = {(x := json.loads(l))["star"]: x for l in contradict.open(encoding="utf-8")}
    bad = 0
    for p in sorted(cards.glob("*.json")):
        f, n = [], str(int(p.stem))
        try:
            x = json.loads(p.read_text(encoding="utf-8"))
            report = plain((reports / f"{int(n):05d}.md").read_text(encoding="utf-8"))
            f += [f"key {k}" for k in set(KEYS) ^ (set(x) - {"follow_up"})]
            if str(x["star"]) != n: f.append("star number")
            if x["verdict"] not in ("show", "show with care", "leave out"): f.append("verdict")
            f += [f"{k} has {len(x[k].split())} words, limit {m}" for k, m in LIMIT.items() if len(x[k].split()) > m]
            if len(x["thirty_seconds"].split()) < 50: f.append("thirty_seconds too short")
            if not 3 <= len(x["numbers"]) <= 8: f.append("3 to 8 numbers")
            for y in x["numbers"]:
                if plain(y["quote"]).strip() not in report: f.append(f"quote not in report: {y['quote'][:60]}")
                q = [float(d) for d in digits(y["quote"])]
                for d in digits(str(y["said"])):
                    step = 10 ** -len(d.split(".")[1]) if "." in d else 10 ** (len(d) - len(d.rstrip("0")))
                    if q and not any(abs(float(d) - s) <= step * .51 + 1e-9 for s in q + [100 * s for s in q] + [s / 365.25 for s in q] + [s * 24 for s in q] + [s / 30.44 for s in q]): f.append(f"said {d} does not follow from {y['quote'][:50]}")
            known = {float(d) for d in digits(report)} | {float(d) for y in x["numbers"] + x.get("follow_up", []) for d in digits(str(y["said"]))}
            f += ["follow_up needs what, said, unit, source" for y in x.get("follow_up", []) if set(y) != {"what", "said", "unit", "source"}]
            for k in LIMIT:
                if BAD.search(x[k]): f.append(f"{k}: word {BAD.search(x[k]).group()!r}")
                text = x[k] if not k.endswith("_de") else re.sub(r"(\d)\.(\d{3})\b", r"\1\2", x[k]).replace(",", ".")
                f += [f"{k}: number {d} is not in the report or in numbers" for d in digits(text) if float(d) > 4 and float(d) not in known]
            due = sum(o["weight"] != "light" for o in said[n]["objections"]) if n in said else 0
            if len(x["objections_checked"]) != due: f.append(f"objections_checked needs {due} entries")
        except (ValueError, KeyError, AttributeError, TypeError) as e:
            f.append(f"{type(e).__name__} {e}")
        bad += bool(f)
        for t in f: print(n, t)
    print("FINDS OK" if not bad else f"{bad} CARDS NOT OK", len(list(cards.glob("*.json"))))
    sys.exit(bool(bad))


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    main(*map(Path, sys.argv[1:]))
