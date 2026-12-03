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
"""Compare the SQL function benchmarks of two Flink versions measured on one runner.

The input is one JMH JSON file per version and round (<label>-r<n>.json), each with one fork.
The iterations of all rounds are pooled per version, and the 99.9% interval is computed as JMH
does. A change counts when the two intervals do not overlap and every round moves the same way.
Writes index.html and data.json to --out and prints a Markdown summary.
"""

import argparse
import glob
import html
import json
import math
import os
import re
import shutil
from statistics import NormalDist, mean, stdev


def t_quantile(p, df):
    """Student t quantile, Cornish-Fisher expansion; within 0.1% of exact for df >= 10."""
    z = NormalDist().inv_cdf(p)
    return (z + (z ** 3 + z) / (4 * df) + (5 * z ** 5 + 16 * z ** 3 + 3 * z) / (96 * df ** 2)
            + (3 * z ** 7 + 19 * z ** 5 + 17 * z ** 3 - 15 * z) / (384 * df ** 3))


def alloc_of(result):
    sec = result.get("secondaryMetrics", {})
    for key in ("gc.alloc.rate.norm", "·gc.alloc.rate.norm"):
        if key in sec:
            return sec[key]["score"]
    return None


def load(results_dir, label):
    """{case: {"samples": [ops/ms...], "rounds": [ops/ms per round], "alloc": [B per round]}}"""
    out = {}
    files = sorted(glob.glob(os.path.join(results_dir, label + "-r*.json")),
                   key=lambda f: int(re.search(r"-r(\d+)\.json$", f).group(1)))
    for f in files:
        rnd = int(re.search(r"-r(\d+)\.json$", f).group(1))
        with open(f) as fh:
            for r in json.load(fh):
                name = r["params"]["name"]
                e = out.setdefault(name, {"samples": [], "rounds": {}, "alloc": []})
                for fork in r["primaryMetric"]["rawData"]:
                    e["samples"].extend(fork)
                e["rounds"][rnd] = r["primaryMetric"]["score"]
                a = alloc_of(r)
                if a is not None:
                    e["alloc"].append(a)
    return out, len(files)


def summarize(e):
    s = e["samples"]
    m = mean(s)
    err = t_quantile(0.9995, len(s) - 1) * stdev(s) / math.sqrt(len(s)) if len(s) > 1 else float("nan")
    return {
        "ns": 1e6 / m,
        "ns_low": 1e6 / (m + err),
        "ns_high": 1e6 / (m - err) if m - err > 0 else float("inf"),
        "iterations": len(s),
        "alloc_bytes": mean(e["alloc"]) if e["alloc"] else None,
    }


def compare(base, head, cases):
    rows = []
    for name in sorted(set(base) | set(head)):
        c = cases.get(name, {})
        row = {"name": name, "expression": c.get("expression", ""), "path": c.get("path", "")}
        if name not in base or name not in head:
            row["missing"] = "base" if name not in base else "head"
            rows.append(row)
            continue
        b, h = summarize(base[name]), summarize(head[name])
        rounds = sorted(set(base[name]["rounds"]) & set(head[name]["rounds"]))
        # time ratio per round: head ns / base ns = base ops / head ops
        per_round = [base[name]["rounds"][r] / head[name]["rounds"][r] - 1 for r in rounds]
        change = h["ns"] / b["ns"] - 1
        separate = h["ns_low"] > b["ns_high"] or h["ns_high"] < b["ns_low"]
        same_way = all(x > 0 for x in per_round) or all(x < 0 for x in per_round)
        verdict = "unclear"
        if separate and same_way:
            verdict = "slower" if change > 0 else "faster"
        row.update({"base": b, "head": h, "change": change, "round_changes": per_round,
                    "verdict": verdict})
        rows.append(row)
    return rows


VERDICTS = {"faster": "faster on master", "slower": "slower on master", "unclear": "within noise"}


def fmt_ns(v):
    return "%.0f" % v if v >= 100 else "%.1f" % v


def fmt_pct(v):
    return ("+" if v >= 0 else "−") + "%.1f%%" % abs(v * 100)


def fmt_b(v):
    return "" if v is None else "%.0f" % v


def markdown(rows, meta):
    lines = ["### SQL functions: Flink %s vs master" % meta["base_version"], ""]
    lines.append("Flink %s (`%s`) vs master `%s` (snapshot `%s`), %d alternating rounds on %s, %s vCPU, JDK %s."
                 % (meta["base_version"], meta["base_commit"][:10], meta["head_commit"][:10],
                    meta["head_snapshot"], meta["rounds"], meta["cpu_model"], meta["cpu_count"], meta["jdk"]))
    lines.append("Change is master relative to %s in time per record; negative is faster on master." % meta["base_version"])
    lines.append("")
    lines.append("| case | %s ns | master ns | change | rounds | verdict | B/record %s → master |" % (meta["base_version"], meta["base_version"]))
    lines.append("|---|---:|---:|---:|---|---|---|")
    for r in ordered(rows):
        if "missing" in r:
            lines.append("| %s | | | | | not in %s | |" % (r["name"], meta["base_version"] if r["missing"] == "base" else "master"))
            continue
        lines.append("| %s | %s | %s | %s | %s | %s | %s → %s |" % (
            r["name"], fmt_ns(r["base"]["ns"]), fmt_ns(r["head"]["ns"]), fmt_pct(r["change"]),
            " ".join(fmt_pct(x) for x in r["round_changes"]), VERDICTS[r["verdict"]],
            fmt_b(r["base"]["alloc_bytes"]), fmt_b(r["head"]["alloc_bytes"])))
    return "\n".join(lines) + "\n"


def ordered(rows):
    def key(r):
        if r["name"] == "baseline":
            return (0, 0)
        if "missing" in r:
            return (2, 0)
        return (1, r["change"])
    return sorted(rows, key=key)


def dot_plot(r, domain):
    """Inline SVG: zero line, the range of the per-round changes, and the pooled change."""
    w, h, pad = 180, 22, 6
    x = lambda v: pad + (max(-domain, min(domain, v)) + domain) / (2 * domain) * (w - 2 * pad)
    lo, hi = min(r["round_changes"]), max(r["round_changes"])
    filled = r["verdict"] != "unclear"
    return ('<svg width="%d" height="%d" viewBox="0 0 %d %d" aria-hidden="true">'
            '<line x1="%.1f" x2="%.1f" y1="2" y2="%d" class="zero"/>'
            '<line x1="%.1f" x2="%.1f" y1="%d" y2="%d" class="range"/>'
            '<circle cx="%.1f" cy="%d" r="4.5" class="%s"/></svg>'
            % (w, h, w, h, x(0), x(0), h - 2, x(lo), x(hi), h // 2, h // 2,
               x(r["change"]), h // 2, "dot" if filled else "dot open"))


PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Flink SQL functions: %(base)s vs master</title>
<style>
  :root { --bg: #fafafa; --surface: #ffffff; --text-primary: #1a1a1a; --text-secondary: #5c5c5c;
          --grid: #e3e3e3; --border: #dcdcdc; }
  @media (prefers-color-scheme: dark) {
    :root { --bg: #0f0f0f; --surface: #1a1a1a; --text-primary: #ededed; --text-secondary: #a3a3a3;
            --grid: #333333; --border: #2e2e2e; }
  }
  body { margin: 0; padding: 32px; background: var(--bg); color: var(--text-primary);
         font: 14px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
  h1 { font-size: 20px; margin: 0 0 4px; }
  p { color: var(--text-secondary); margin: 4px 0; max-width: 980px; }
  a { color: inherit; }
  table { border-collapse: collapse; margin-top: 20px; background: var(--surface);
          border: 1px solid var(--border); border-radius: 8px; }
  th, td { padding: 6px 12px; border-bottom: 1px solid var(--grid); text-align: left; vertical-align: middle; }
  th { font-weight: 600; font-size: 12px; color: var(--text-secondary); }
  td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
  td.expr { font: 12px ui-monospace, SFMono-Regular, Menlo, monospace; color: var(--text-secondary);
            max-width: 340px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  tr.faster td.verdict, tr.slower td.verdict { font-weight: 600; }
  svg .zero { stroke: var(--text-secondary); stroke-width: 1; }
  svg .range { stroke: var(--text-secondary); stroke-width: 2; stroke-linecap: round; }
  svg .dot { fill: var(--text-primary); }
  svg .dot.open { fill: var(--surface); stroke: var(--text-primary); stroke-width: 1.5; }
</style>
</head>
<body>
<h1>Flink SQL built-in functions: %(base)s vs master</h1>
<p>Flink %(base)s (<a href="https://github.com/apache/flink/commit/%(base_commit)s">%(base_commit_s)s</a>)
against master <a href="https://github.com/apache/flink/commit/%(head_commit)s">%(head_commit_s)s</a>
(snapshot %(head_snapshot)s), measured once on %(cpu_model)s, %(cpu_count)s vCPU, JDK %(jdk)s.
<a href="%(run_url)s">Workflow run</a>.</p>
<p>The same benchmark code ran against both versions in %(rounds)d rounds that alternate which version
goes first, one JMH fork per version and round, 10 iterations of 1 s. Change is the time per record on
master relative to %(base)s: negative means master is faster. The line shows the range of the
per-round changes, the dot the change over all iterations. A filled dot marks a change where the 99.9%%
intervals of the two versions do not overlap and every round moves the same way; an open dot is
within the noise. <code>baseline</code> runs no function and shows the change in everything around it.</p>
<table>
<thead><tr><th>case</th><th>expression</th><th class="num">%(base)s<br>ns/record</th>
<th class="num">master<br>ns/record</th><th class="num">change</th><th>%(domain_label)s</th>
<th>verdict</th><th class="num">bytes/record<br>%(base)s → master</th></tr></thead>
<tbody>
%(rows)s
</tbody>
</table>
<p><a href="data.json">data.json</a> holds every number on this page; the raw JMH output of each round is in
<a href="https://github.com/MartijnVisser/flink-benchmarks/tree/gh-pages/compare/%(base)s/raw">raw/</a>.</p>
</body>
</html>
"""


def page(rows, meta):
    measured = [r for r in rows if "missing" not in r]
    extent = max([abs(x) for r in measured for x in r["round_changes"] + [r["change"]]] + [0.05])
    domain = math.ceil(extent * 10) / 10
    body = []
    for r in ordered(rows):
        esc = html.escape
        expr = '<td class="expr" title="%s">%s</td>' % (esc(r["expression"]), esc(r["expression"]))
        if "missing" in r:
            body.append('<tr><td>%s</td>%s<td colspan="6">not available in %s</td></tr>'
                        % (esc(r["name"]), expr, meta["base_version"] if r["missing"] == "base" else "master"))
            continue
        body.append(
            '<tr class="%s"><td title="%s">%s</td>%s<td class="num">%s</td><td class="num">%s</td>'
            '<td class="num">%s</td><td title="per round: %s">%s</td><td class="verdict">%s</td>'
            '<td class="num">%s → %s</td></tr>'
            % (r["verdict"], esc(r["path"]), esc(r["name"]), expr, fmt_ns(r["base"]["ns"]),
               fmt_ns(r["head"]["ns"]), fmt_pct(r["change"]),
               ", ".join(fmt_pct(x) for x in r["round_changes"]), dot_plot(r, domain),
               VERDICTS[r["verdict"]],
               fmt_b(r["base"]["alloc_bytes"]), fmt_b(r["head"]["alloc_bytes"])))
    return PAGE % {
        "base": html.escape(meta["base_version"]), "base_commit": meta["base_commit"],
        "base_commit_s": meta["base_commit"][:10], "head_commit": meta["head_commit"],
        "head_commit_s": meta["head_commit"][:10], "head_snapshot": html.escape(meta["head_snapshot"]),
        "cpu_model": html.escape(meta["cpu_model"]), "cpu_count": html.escape(str(meta["cpu_count"])),
        "jdk": html.escape(meta["jdk"]), "run_url": html.escape(meta["run_url"]), "rounds": meta["rounds"],
        "domain_label": "−%d%% … +%d%%" % (domain * 100, domain * 100), "rows": "\n".join(body),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--results-dir", required=True)
    p.add_argument("--cases-json", required=True)
    p.add_argument("--out", required=True)
    for k in ("base-version", "base-commit", "head-commit", "head-snapshot", "cpu-model", "cpu-count",
              "jdk", "run-url"):
        p.add_argument("--" + k, required=True)
    a = p.parse_args()
    with open(a.cases_json) as f:
        cases = {c["name"]: c for c in json.load(f)}
    base, n_base = load(a.results_dir, "base")
    head, n_head = load(a.results_dir, "head")
    meta = {k.replace("-", "_"): getattr(a, k.replace("-", "_")) for k in
            ("base-version", "base-commit", "head-commit", "head-snapshot", "cpu-model", "cpu-count", "jdk", "run-url")}
    meta["rounds"] = min(n_base, n_head)
    rows = compare(base, head, cases)
    os.makedirs(os.path.join(a.out, "raw"), exist_ok=True)
    for f in glob.glob(os.path.join(a.results_dir, "*.json")):
        shutil.copy(f, os.path.join(a.out, "raw", os.path.basename(f)))
    with open(os.path.join(a.out, "data.json"), "w") as f:
        json.dump({"meta": meta, "cases": rows}, f, indent=1)
    with open(os.path.join(a.out, "index.html"), "w") as f:
        f.write(page(rows, meta))
    print(markdown(rows, meta))


if __name__ == "__main__":
    main()
