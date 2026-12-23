"""Checks the plain sentences that an AI model wrote with plain_prompt.txt.

python texts/check_plain.py PLAIN.jsonl FORMS_FOLDER [--show N] [--keep GOOD.jsonl]
PLAIN.jsonl has one answer per line, FORMS_FOLDER one NNNNN.json per star from reading/check_form.py. A sentence with a fault is
named and must not be used: too long, a forbidden word, a number that does not stand in the form, or no word of doubt.
--keep writes the sentences without a fault, so that only the others are asked again. --show prints the N earliest ones.
The exit code is 0 only without a fault. The word lists hold German words too, because half of the sentences are German.
"""
import collections, json, re, sys
from pathlib import Path
LIMIT = {"plain": 30, "why": 26, "plain_de": 32, "why_de": 28}
BAD = re.compile(r"discover|entdeck|proven|bewies|bewiesen|unique|einzigartig|first|erstmal|never seen|noch nie|!|[\u2012-\u2015]|\d{8,}|missed|missing from|unlisted|nobody|niemand|\u00fcberseh|fehlt[^.]{0,25}(?:katalog|list)|(?:katalog|list)[^.]{0,30}(?:fehlt|kannten)|eclipsing|Gaia|TESS|ASAS|ZTF", re.I)
SOFT = {"en": re.compile(r"probabl|perhaps|likely|may|might|could|seem|appear|possib|looks", re.I), "de": re.compile(r"wohl|vermutlich|vielleicht|wahrscheinlich|m\u00f6glich|k\u00f6nnt|scheint|d\u00fcrfte|offenbar|mutma\u00df", re.I)}


def numbers(t):
    return [float(x.replace(",", "")) for x in re.findall(r"\d+(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?", t)]


def faults(x, form):
    f, given = [], numbers(json.dumps(form, ensure_ascii=False))
    given += [100 * v for v in given] + [24 * v for v in given] + [1440 * v for v in given] + [v / 365.25 for v in given] + [v / 30.44 for v in given] + [v / 7 for v in given]
    for k, most in LIMIT.items():
        t = x[k]
        if len(t.split()) > most: f.append(f"{k} {len(t.split())} words")
        if BAD.search(t): f.append(f"{k} word {BAD.search(t).group()}")
        u = re.sub(r"(\d)\.(\d{3})\b", r"\1\2", t).replace(",", ".") if k.endswith("_de") else t
        for v in numbers(u):
            d = f"{v:g}"
            step = 10 ** -len(d.split(".")[1]) if "." in d else 10 ** (len(d) - len(d.rstrip("0"))) if v >= 100 else 1
            if v > 4 and not any(abs(v - g) <= step * .51 for g in given): f.append(f"{k} number {d}")
    for k, l in (("plain", "en"), ("plain_de", "de")):
        if not SOFT[l].search(x[k] + " " + x["why" + k[5:]]): f.append(f"{k} no doubt word")
    return f


if __name__ == "__main__":
    rows, count, bad = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8")], collections.Counter(), []
    for x in rows:
        form = json.loads((Path(sys.argv[2]) / f"{int(x['star']):05d}.json").read_text(encoding="utf-8"))["fields"]
        f = faults(x, form)
        if f: bad.append((x["star"], f)); count.update(re.sub(r" [\d.]+( words)?$", r"\1", t) for t in f)
    print(len(rows), "stars", len(bad), "with a fault", count.most_common(14))
    for b in bad[:12]: print(*b)
    if "--keep" in sys.argv:
        wrong = {n for n, _ in bad}
        Path(sys.argv[sys.argv.index("--keep") + 1]).write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in rows if x["star"] not in wrong), encoding="utf-8")
    if "--show" in sys.argv:
        for x in rows[:int(sys.argv[sys.argv.index("--show") + 1])]: print(x["star"], "|", x["plain"], "|", x["why"], "|", x["plain_de"], "|", x["why_de"])
    print("PLAIN OK" if not bad else "PLAIN HAS FAULTS")
    sys.exit(bool(bad))
