#!/usr/bin/env python3
################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
################################################################################
"""Append one nightly run of the SQL function benchmarks to the published history.

Reads the JMH JSON result, converts throughput to nanoseconds per record, and updates in the
data directory (normally a checkout of the gh-pages branch):

  data/raw/<run id>.json   the JMH JSON as produced, kept for later analysis
  data/history.json        one entry per run, read by the chart page
  data/otava/<case>.csv    one row per run for each case, for Apache Otava
  data/otava/otava.yaml    Otava test definitions for those files
  data/cases.json          the benchmark cases (expression, path) of the latest run

Prints a Markdown summary for the job summary to stdout.
"""

import argparse
import csv
import json
import math
import os
import shutil
import sys
from datetime import datetime, timezone

METRIC_ALLOC = ("gc.alloc.rate.norm", "\u00b7gc.alloc.rate.norm")


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--jmh-json", required=True)
    p.add_argument("--cases-json", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--flink-commit", required=True)
    p.add_argument("--flink-commit-time", required=True)
    p.add_argument("--flink-snapshot", required=True)
    p.add_argument("--cpu-model", required=True)
    p.add_argument("--cpu-count", required=True, type=int)
    p.add_argument("--jdk", required=True)
    p.add_argument("--runner-image", default="")
    p.add_argument("--run-url", default="")
    p.add_argument("--time", default=None, help="ISO-8601 UTC; defaults to now")
    return p.parse_args()


def case_name(entry):
    params = entry.get("params") or {}
    if "name" in params:
        return params["name"]
    method = entry["benchmark"].rsplit(".", 1)[-1]
    if params:
        return method + ":" + ",".join(str(v) for _, v in sorted(params.items()))
    return method


def to_ns(ops_per_ms):
    return 1e6 / ops_per_ms if ops_per_ms > 0 else None


def convert(entry):
    primary = entry["primaryMetric"]
    if primary["scoreUnit"] != "ops/ms":
        raise ValueError("Expected ops/ms, got %s for %s" % (primary["scoreUnit"], entry["benchmark"]))
    score = primary["score"]
    error = primary.get("scoreError")
    result = {"ns": to_ns(score), "ops_per_ms": score}
    if isinstance(error, (int, float)) and not math.isnan(error) and error < score:
        result["ns_low"] = to_ns(score + error)
        result["ns_high"] = to_ns(score - error)
    secondary = entry.get("secondaryMetrics") or {}
    for key in METRIC_ALLOC:
        if key in secondary:
            result["alloc_bytes"] = secondary[key]["score"]
            break
    result["benchmark"] = entry["benchmark"]
    return result


def load_json(path, default):
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return default


def write_json(path, value):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(value, f, indent=1, sort_keys=True)
        f.write("\n")
    os.replace(tmp, path)


def write_otava_inputs(data, runs):
    """One CSV per case, so a case added later has no empty cells in older rows."""
    otava_dir = os.path.join(data, "otava")
    os.makedirs(otava_dir, exist_ok=True)
    names = sorted({n for r in runs for n in r["results"]})
    tests = []
    for name in names:
        rows = [r for r in runs if r["results"].get(name, {}).get("ns") is not None]
        with_alloc = all("alloc_bytes" in r["results"][name] for r in rows)
        header = ["time", "commit", "cpu", "ns"] + (["alloc_bytes"] if with_alloc else [])
        with open(os.path.join(otava_dir, name + ".csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            for r in rows:
                res = r["results"][name]
                row = [r["time"], r["flink"]["commit"][:10], r["env"]["cpu_model"], "%.3f" % res["ns"]]
                if with_alloc:
                    row.append("%.1f" % res["alloc_bytes"])
                w.writerow(row)
        tests.append((name, with_alloc))
    with open(os.path.join(otava_dir, "otava.yaml"), "w") as f:
        f.write("# Generated by record_results.py. From this directory:\n")
        f.write("#   OTAVA_CONFIG=otava.yaml otava analyze <case> [<case> ...]\n")
        f.write("tests:\n")
        for name, with_alloc in tests:
            f.write("  %s:\n    type: csv\n    file: %s.csv\n" % (name, name))
            f.write("    time_column: time\n    attributes: [commit, cpu]\n    metrics:\n")
            f.write("      ns:\n        direction: -1\n")
            if with_alloc:
                f.write("      alloc_bytes:\n        direction: -1\n")
    return names


def fmt(v, digits=1):
    return "" if v is None else ("%.*f" % (digits, v))


def summary(run, previous, cases):
    lines = [
        "### SQL function benchmarks",
        "",
        "Flink `%s` (%s, snapshot `%s`) on %s, %d vCPU, JDK %s"
        % (
            run["flink"]["commit"][:10],
            run["flink"]["commit_time"],
            run["flink"]["snapshot"],
            run["env"]["cpu_model"],
            run["env"]["cpu_count"],
            run["env"]["jdk"],
        ),
        "",
    ]
    if previous:
        same_cpu = previous["env"]["cpu_model"] == run["env"]["cpu_model"]
        lines.append(
            "Compared with the previous run on Flink `%s`%s."
            % (
                previous["flink"]["commit"][:10],
                "" if same_cpu else " (different CPU model: %s)" % previous["env"]["cpu_model"],
            )
        )
        lines.append("")
    nightly = [n for n, c in cases.items() if c.get("path") != "Full matrix"]
    if any(n in run["results"] for n in nightly):
        missing = sorted(n for n in nightly if n not in run["results"])
        if missing:
            lines.append("> [!WARNING]")
            lines.append("> No result for: " + ", ".join(missing) + ". See the benchmark log.")
            lines.append("")
    lines.append("| case | ns/record | ± | vs previous | B/record | path |")
    lines.append("|---|---:|---:|---:|---:|---|")
    for name in sorted(run["results"]):
        r = run["results"][name]
        half = None
        if "ns_low" in r and "ns_high" in r:
            half = (r["ns_high"] - r["ns_low"]) / 2
        delta = ""
        if previous and name in previous["results"] and previous["results"][name].get("ns"):
            p = previous["results"][name]["ns"]
            delta = "%+.1f%%" % ((r["ns"] - p) / p * 100)
        lines.append(
            "| %s | %s | %s | %s | %s | %s |"
            % (
                name,
                fmt(r["ns"]),
                fmt(half),
                delta,
                fmt(r.get("alloc_bytes"), 0),
                cases.get(name, {}).get("path", ""),
            )
        )
    return "\n".join(lines) + "\n"


def main():
    args = parse_args()
    now = args.time or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with open(args.jmh_json) as f:
        jmh = json.load(f)
    if not jmh:
        sys.exit("No benchmark results in %s" % args.jmh_json)
    with open(args.cases_json) as f:
        cases = {c["name"]: c for c in json.load(f)}

    data = os.path.join(args.data_dir, "data")
    raw_dir = os.path.join(data, "raw")
    os.makedirs(raw_dir, exist_ok=True)

    run_id = now.replace(":", "").replace("-", "")[:13] + "-" + args.flink_commit[:10]
    raw_name = run_id + ".json"
    shutil.copyfile(args.jmh_json, os.path.join(raw_dir, raw_name))

    results = {}
    for entry in jmh:
        results[case_name(entry)] = convert(entry)

    run = {
        "id": run_id,
        "time": now,
        "run_url": args.run_url,
        "raw": "raw/" + raw_name,
        "flink": {
            "commit": args.flink_commit,
            "commit_time": args.flink_commit_time,
            "snapshot": args.flink_snapshot,
        },
        "env": {
            "cpu_model": args.cpu_model,
            "cpu_count": args.cpu_count,
            "jdk": args.jdk,
            "runner_image": args.runner_image,
        },
        "results": results,
    }

    history_path = os.path.join(data, "history.json")
    history = load_json(history_path, {"runs": []})
    previous = history["runs"][-1] if history["runs"] else None
    history["runs"].append(run)
    write_json(history_path, history)
    write_json(os.path.join(data, "cases.json"), sorted(cases.values(), key=lambda c: c["name"]))
    write_otava_inputs(data, history["runs"])

    sys.stdout.write(summary(run, previous, cases))


if __name__ == "__main__":
    main()
