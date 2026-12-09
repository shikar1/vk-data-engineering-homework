import csv
import hashlib
import json
import math
from pathlib import Path


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def check_hashes(reference):
    freq = reference / "results-20261021-165303-339"
    salaries = reference / "salary-results-20261021-170808-263"
    checks = {}
    for folder, manifest_name in ((freq, "manifest.json"), (salaries, "completion.json")):
        manifest = json.loads((folder / manifest_name).read_text(encoding="utf-8-sig"))
        for name, metadata in manifest["files"].items():
            path = folder / name
            actual = hashlib.sha256(path.read_bytes()).hexdigest()
            checks[str(path)] = {"sha256": actual, "matches": actual == metadata["sha256"]}
    if not all(r["matches"] for r in checks.values()):
        raise ValueError("HW3 artifacts fail SHA256 verification")
    return checks


def compare_reference(stats, reference, output, synthetic):
    from pyspark.sql import functions as F
    if synthetic:
        (output / "hw3_comparison.json").write_text(json.dumps({"state": "SKIPPED_SYNTHETIC"}), encoding="utf-8")
        return
    hashes = check_hashes(reference)
    rows = [r.asDict() for r in stats.collect()]
    actual = {tuple(r["stack"]): r for r in rows}
    expected = {}
    for size, name in ((1, "skills"), (2, "pairs"), (3, "triples")):
        for r in read_csv(reference / "results-20261021-165303-339" / (name + ".csv")):
            expected[tuple(r[f"skill_{i}"] for i in range(1, size + 1))] = int(r["count"])
    differences = []
    for key in actual.keys() | expected.keys():
        count = actual.get(key, {}).get("vacancies")
        if count != expected.get(key):
            differences.append({"stack": key, "actual": count, "hw3": expected.get(key)})
    old_salary = {r["stack"]: r for r in read_csv(reference / "salary-results-20261021-170808-263" / "stack-salaries.csv")}
    salary_diffs = []
    new_rule_diffs = []
    for key, r in actual.items():
        old = old_salary.get(" + ".join(key))
        if old is None:
            salary_diffs.append({"stack": key, "reason": "missing_reference"})
            continue
        old_median = float(old["median_salary_rub"]) if old["median_salary_rub"] else None
        same = (old_median is None and r["median_hw3"] is None) or (old_median is not None and r["median_hw3"] is not None and math.isclose(old_median, r["median_hw3"], abs_tol=1e-8, rel_tol=0))
        if int(old["salary_count"]) != r["salary_count_hw3"] or not same:
            salary_diffs.append({"stack": key, "actual": r, "hw3": old})
        if r["salary_count"] != r["salary_count_hw3"] or r["median_raw"] != r["median_hw3"]:
            new_rule_diffs.append({"stack": key, "salary_count_hw3": r["salary_count_hw3"], "salary_count_new": r["salary_count"],
                                   "median_hw3": r["median_hw3"], "median_new_unmasked": r["median_raw"]})
    tops = []
    for size in (1, 2, 3):
        top = sorted((k for k in expected if len(k) == size), key=lambda k: (-expected[k], k))[:10]
        new_top = sorted((k for k in actual if len(k) == size), key=lambda k: (-actual[k]["vacancies"], k))[:10]
        for rank, key in enumerate(top, 1):
            r = actual.get(key, {})
            tops.append({"size": size, "rank": rank, "stack": key, "same_top_order": top == new_top,
                         "hw3_vacancies": expected[key], "new_vacancies": r.get("vacancies"),
                         "hw3_median": r.get("median_hw3"), "new_unmasked_median": r.get("median_raw"),
                         "salary_count_hw3": r.get("salary_count_hw3"), "salary_count_new": r.get("salary_count"),
                         "median_at_30": r.get("median_raw") if r.get("salary_count", 0) >= 30 else None})
    summary = {"hashes": hashes, "frequency_differences": len(differences), "compatible_salary_differences": len(salary_diffs),
               "new_rule_differences": len(new_rule_diffs), "new_rule_reason": "gross=true converted by configured factor; out-of-range net salaries excluded; threshold 30 masks medians only"}
    for name, value in (("hw3_comparison", summary), ("hw3_frequency_differences", differences),
                        ("hw3_salary_differences", salary_diffs), ("new_rule_differences", new_rule_diffs), ("hw3_top10", tops)):
        (output / (name + ".json")).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    if differences or salary_diffs or not all(r["same_top_order"] for r in tops):
        raise ValueError("HW3 compatible calculation differs; inspect difference files")
