"""Evaluate one or two independently completed review sheets against a sealed kit."""

if __name__ == "__main__":
    from cat1.evaluate_review import main

    raise SystemExit(main())

import argparse
from collections import Counter
import csv
import json
import math
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from tools.run_class import require_release_manifest
from .ai_review import VERDICTS
from .config import REVIEW_SEED, REVIEW_SIZE
from .review_kit import (
    ANSWER_FIELDS, CATEGORIES, CONFIDENCES, KIT_SUPPORT, REASONS, code_for, sha256_file, write_json,
)
from .stats import CONFIDENCE_LEVEL, Z95, wilson


SYNTHETIC = "SYNTHETIC TEST DATA, NOT A RESULT"
AI_LABELS = set(CATEGORIES) | ((set(VERDICTS) | set(VERDICTS.values())) - {""})


def distinct_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key}")
        result[key] = value
    return result


def exact_source_id(value):
    if not isinstance(value, str) or re.fullmatch(r"[1-9][0-9]{0,18}", value) is None:
        raise ValueError("expected an exact positive decimal int64 source_id")
    if int(value) >= 1 << 63:
        raise ValueError("source_id exceeds signed int64")
    return value


def valid_hash(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def check_key(path, kit):
    key = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=distinct_object)
    if not isinstance(key, dict) or set(key) != {
        "seed", "population_size", "numpy_version", "population_sha256", "mapping", "kit_sha256",
    }:
        raise ValueError("unexpected key schema")
    population = key["population_size"]
    if (type(population) is not int or population < 1 or key["seed"] != REVIEW_SEED
            or type(key["seed"]) is not int or not valid_hash(key["population_sha256"])
            or not isinstance(key["numpy_version"], str) or not key["numpy_version"]):
        raise ValueError("invalid or empty sampling metadata")
    size = min(population, REVIEW_SIZE)
    if not isinstance(key["mapping"], list) or len(key["mapping"]) != size:
        raise ValueError("invalid sample size in key")
    mapping = {}
    for index, row in enumerate(key["mapping"], 1):
        if not isinstance(row, dict) or set(row) != {"code", "source_id"} or row["code"] != code_for(index):
            raise ValueError("invalid or duplicate panel code in key")
        mapping[row["code"]] = exact_source_id(row["source_id"])
    if len(set(mapping.values())) != size:
        raise ValueError("duplicate source_id in key")
    expected = set(KIT_SUPPORT) | {f"{code}.png" for code in mapping}
    hashes = key["kit_sha256"]
    if not isinstance(hashes, dict) or hashes.keys() != expected or any(
        not valid_hash(value) for value in hashes.values()
    ):
        raise ValueError("unexpected kit hash manifest")
    if {entry.name for entry in kit.iterdir()} != expected:
        raise ValueError("kit file set changed")
    for name in sorted(expected):
        entry = kit / name
        if entry.is_symlink() or not entry.is_file() or sha256_file(entry) != hashes[name]:
            raise ValueError(f"kit hash mismatch for {name}")
    return population, mapping


def csv_rows(path, fields, synthetic):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        first = stream.readline()
        if first.rstrip("\r\n") == SYNTHETIC:
            if not synthetic:
                raise ValueError("synthetic input cannot be used for real results")
        else:
            stream.seek(0)
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != list(fields):
            raise ValueError(f"{path.name}: unexpected CSV columns")
        for values in reader:
            if len(values) != len(fields):
                raise ValueError(f"{path.name}: invalid CSV row length")
            yield dict(zip(fields, values, strict=True))


def read_answers(path, mapping, synthetic):
    rows = {}
    for row in csv_rows(path, ANSWER_FIELDS, synthetic):
        code = row["code"]
        if code not in mapping:
            raise ValueError("unknown review code")
        if code in rows:
            raise ValueError(f"duplicate answer for {code}")
        category, reason, other = (row[field] for field in ("category", "reason", "other_reason"))
        if category not in CATEGORIES or row["confidence"] not in CONFIDENCES:
            raise ValueError(f"{code}: missing or unknown category or confidence")
        if (category == "artefact" and reason not in REASONS) or (category != "artefact" and reason):
            raise ValueError(f"{code}: invalid artefact reason")
        if (reason == "other" and not other.strip()) or (reason != "other" and other):
            raise ValueError(f"{code}: invalid other_reason")
        rows[code] = row
    if rows.keys() != mapping.keys():
        raise ValueError("incomplete answer sheet")
    return rows


def read_ai(path, synthetic):
    verdicts = {}
    for row in csv_rows(path, ("source_id", "verdict"), synthetic):
        sid = exact_source_id(row["source_id"])
        if sid in verdicts:
            raise ValueError("duplicate source_id in AI verdicts")
        verdict = row["verdict"]
        if verdict and verdict not in AI_LABELS:
            raise ValueError("unknown AI verdict")
        verdicts[sid] = verdict
    return verdicts


def rate_rows(reviews, size, population):
    fpc = math.sqrt((population - size) / (population - 1)) if population > 1 else 0.0
    for number, review in enumerate(reviews, 1):
        counts = Counter(row["category"] for row in review.values())
        artefacts, unclear = counts["artefact"], counts["unclear"]
        for measure, count in (("artefact", artefacts), ("unclear", unclear),
                               ("best_case", artefacts), ("worst_case", artefacts + unclear)):
            yield (number, measure, count, size, count / size, *wilson(count, size),
                   *wilson(count, size, z=Z95 * fpc))


def kappa(first, second, codes):
    size = len(codes)
    a = Counter(first[code]["category"] for code in codes)
    b = Counter(second[code]["category"] for code in codes)
    agreements = sum(first[code]["category"] == second[code]["category"] for code in codes)
    chance_numerator = sum(a[category] * b[category] for category in CATEGORIES)
    numerator = agreements * size - chance_numerator
    denominator = size**2 - chance_numerator
    return {
        "cohen_kappa": numerator / denominator if denominator else None,
        "kappa_missing_reason": None if denominator else "chance agreement is one",
        "category_agreements": agreements,
        "category_disagreements": size - agreements,
        "observed_agreement": agreements / size,
        "chance_agreement": chance_numerator / size**2,
    }


def confusion_rows(reviews, mapping, verdicts):
    labels = sorted({verdicts.get(sid) for sid in mapping.values()} - {None, ""})
    for number, review in enumerate(reviews, 1):
        counts = Counter((review[code]["category"], verdicts[sid]) for code, sid in mapping.items()
                         if verdicts.get(sid))
        for category in CATEGORIES:
            for label in labels:
                yield number, category, label, counts[category, label]


def write_table(path, fields, rows, synthetic):
    with path.open("w", encoding="utf-8", newline="") as stream:
        if synthetic:
            stream.write(SYNTHETIC + "\n")
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)


def evaluate(data, answers, key, kit, ai_verdicts, *, real_reviews=False, synthetic_test=False):
    require_release_manifest(data)
    if real_reviews == synthetic_test:
        raise ValueError("choose exactly one of --real-reviews or --synthetic-test")
    if not 1 <= len(answers) <= 2 or (len(answers) == 2 and answers[0].samefile(answers[1])):
        raise ValueError("supply one or two distinct answer sheets")
    out = data / "review_evaluation"
    if out.exists():
        raise FileExistsError("review_evaluation must not already exist")
    population, mapping = check_key(key, kit)
    reviews = [read_answers(path, mapping, synthetic_test) for path in answers]
    verdicts = read_ai(ai_verdicts, synthetic_test)
    size = len(mapping)
    missing_ai = [(code, "empty_verdict" if sid in verdicts else "no_verdict_row")
                  for code, sid in mapping.items() if not verdicts.get(sid)]
    agreement = kappa(*reviews, mapping) if len(reviews) == 2 else {
        "cohen_kappa": None, "kappa_missing_reason": "only one reviewer",
    }
    summary = {
        "mode": "synthetic_test" if synthetic_test else "real_reviews",
        "population_size": population, "sample_size": size, "sampling_fraction": size / population,
        "reviewers": len(reviews), "confidence_level": CONFIDENCE_LEVEL,
        "ai_paired_sources": size - len(missing_ai), "ai_missing_sources": len(missing_ai),
        "ai_comparison_missing_reason": "no sampled AI verdicts" if len(missing_ai) == size else None,
        **agreement,
    }
    if synthetic_test:
        summary = {"notice": SYNTHETIC, **summary}
    # atomic-publication: out
    with TemporaryDirectory(dir=out.parent) as temp:
        staged = Path(temp) / out.name
        staged.mkdir(mode=0o700)

        def table(name, fields, rows):
            write_table(staged / f"{name}.csv", fields, rows, synthetic_test)

        table("rates", ("reviewer", "measure", "count", "sample_size", "share", "wilson95_low",
                        "wilson95_high", "fpc_wilson95_low", "fpc_wilson95_high"),
              rate_rows(reviews, size, population))
        table("human_vs_ai", ("reviewer", "human_category", "ai_verdict", "count"),
              confusion_rows(reviews, mapping, verdicts))
        table("ai_missing", ("code", "reason"), missing_ai)
        table("judgements", ("reviewer", *ANSWER_FIELDS),
              ((number, *(review[code][field] for field in ANSWER_FIELDS))
               for number, review in enumerate(reviews, 1) for code in mapping))
        if len(reviews) == 2:
            first, second = reviews
            table("disagreements", ("code", "reviewer_1_category", "reviewer_2_category", "fields_differ"),
                  ((code, first[code]["category"], second[code]["category"],
                    "|".join(field for field in ANSWER_FIELDS[1:-1] if first[code][field] != second[code][field]))
                   for code in mapping if any(first[code][field] != second[code][field]
                                              for field in ANSWER_FIELDS[1:-1])))
        write_json(staged / "summary.json", summary)
        staged.rename(out)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--answers", type=Path, nargs="+", required=True, metavar="CSV")
    parser.add_argument("--key", type=Path, help="Defaults to DATA/kit_key/key.json.")
    parser.add_argument("--kit", type=Path, help="Defaults to DATA/kit.")
    parser.add_argument("--ai-verdicts", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--real-reviews", action="store_true")
    mode.add_argument("--synthetic-test", action="store_true")
    args = parser.parse_args(argv)
    evaluate(args.data, args.answers, args.key or args.data / "kit_key" / "key.json",
             args.kit or args.data / "kit", args.ai_verdicts,
             real_reviews=args.real_reviews, synthetic_test=args.synthetic_test)
