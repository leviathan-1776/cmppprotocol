"""分析文本解码微基准配对数据；吞吐比为基线耗时/候选耗时。"""
import argparse
import csv
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

from importlib.util import module_from_spec, spec_from_file_location

spec = spec_from_file_location("paired_statistics", Path(__file__).with_name("analyze-burst.py"))
paired_statistics = module_from_spec(spec)
sys.dont_write_bytecode = True
spec.loader.exec_module(paired_statistics)


def analyze(paths):
    groups = defaultdict(dict)
    for path in paths:
        with Path(path).open(encoding="utf-8-sig", newline="") as source:
            for row in csv.DictReader(source):
                key = (int(row["pair"]), row["variant"])
                if key in groups[row["sample"]]:
                    raise ValueError(f"Duplicate row: {row['sample']} {key}")
                groups[row["sample"]][key] = row
    result = {}
    for sample, rows in groups.items():
        for variant in ("baseline", "candidate"):
            hashes = {r["binary_sha256"] for (_, v), r in rows.items() if v == variant}
            if len(hashes) != 1:
                raise ValueError(f"Missing or mixed binary versions: {sample} {variant}")
        ratios, times = [], {"baseline": [], "candidate": []}
        allocations, sizes = defaultdict(list), defaultdict(list)
        for pair in sorted({key[0] for key in rows}):
            base, candidate = rows[(pair, "baseline")], rows[(pair, "candidate")]
            if base["iterations"] != candidate["iterations"]:
                raise ValueError("Mismatched iteration counts")
            ratios.append(float(base["ns_per_call"]) / float(candidate["ns_per_call"]))
            for variant, row in (("baseline", base), ("candidate", candidate)):
                times[variant].append(float(row["ns_per_call"]))
                allocations[variant].append(float(row["allocations_per_call"]))
                sizes[variant].append(float(row["bytes_per_call"]))
        lower, upper = paired_statistics.interval(ratios)
        result[sample] = {
            "pairs": len(ratios),
            "throughput_ratio": statistics.median(ratios),
            "ci95": [lower, upper],
            "decision": ("screen_only" if len(ratios) < 7 else "pass" if lower >= 1
                         else "extend_to_15" if lower <= 1 <= upper and len(ratios) < 15 else "not_passed"),
            "median_ns": {key: statistics.median(values) for key, values in times.items()},
            "allocations": {key: statistics.median(values) for key, values in allocations.items()},
            "bytes": {key: statistics.median(values) for key, values in sizes.items()},
        }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", nargs="+")
    args = parser.parse_args()
    print(json.dumps(analyze(args.csv), ensure_ascii=False, indent=2))
