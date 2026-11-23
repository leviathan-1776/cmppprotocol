"""消费方式敏感性诊断；不同 event_batch 的结果不是协议库优化验收。"""
import argparse
import csv
import json
import runpy
import statistics
from collections import defaultdict
from pathlib import Path


def analyze(path):
    helpers = runpy.run_path(str(Path(__file__).with_name("analyze-burst.py")))
    healthy, interval = helpers["healthy"], helpers["interval"]
    groups = defaultdict(dict)
    with Path(path).open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            batch = int(row["consumer_event_batch"])
            if row["variant"] not in ("single", "batched") or not 1 <= batch <= 256:
                raise ValueError("invalid consumer variant or batch size")
            if (row["variant"] == "single") != (batch == 1):
                raise ValueError("consumer variant does not match batch size")
            if healthy(row):
                events = int(row["responses"]) + int(row["delivers"])
                batches = int(row["consumer_batches"])
                if not batches <= events <= batches * batch:
                    raise ValueError("consumer batch accounting mismatch")
            key = (int(row["pair"]), row["variant"])
            if key in groups[row["scenario"]]:
                raise ValueError(f"duplicate pair: {row['scenario']} {key}")
            groups[row["scenario"]][key] = row
    result = {}
    for scenario, rows in groups.items():
        if len({r["binary_sha256"] for r in rows.values()}) != 1:
            raise ValueError("consumer comparison requires the same binary")
        pairs, invalid = [], []
        for pair in sorted({p for p, _ in rows}):
            single, batched = rows.get((pair, "single")), rows.get((pair, "batched"))
            if not single or not batched or not healthy(single) or not healthy(batched):
                invalid.append(pair)
                continue
            if single["arguments"].rsplit(" event_batch=", 1)[0] != batched["arguments"].rsplit(" event_batch=", 1)[0]:
                raise ValueError("non-consumer parameters differ")
            pairs.append((single, batched))
        summary = {
            "healthy_pairs": len(pairs), "invalid_pairs": invalid,
            "healthy_runs": {v: sum(healthy(r) for (_, variant), r in rows.items() if variant == v)
                             for v in ("single", "batched")},
            "metrics": {}, "scope": "consumer sensitivity only; not library acceptance",
        }
        for metric in ("responses", "delivers", "consumer_batches"):
            ratios = [int(b[metric]) / int(s[metric]) for s, b in pairs if int(s[metric]) > 0]
            if ratios:
                summary["metrics"][metric] = {
                    "median_batched_over_single": statistics.median(ratios),
                    "ci95": interval(ratios),
                }
        result[scenario] = summary
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv")
    args = parser.parse_args()
    print(json.dumps(analyze(args.csv), ensure_ascii=False, indent=2))
