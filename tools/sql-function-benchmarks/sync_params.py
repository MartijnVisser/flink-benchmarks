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
"""Rewrite the JMH @Param lists of the SQL function benchmarks from SqlFunctionCases.

JMH needs the parameter values as annotation constants, so they are copied from the registry.
SqlFunctionCasesTest fails when they drift. Usage, after `mvn package -DskipTests`:

  java -cp target/benchmarks.jar org.apache.flink.sql.benchmark.SqlFunctionCases > cases.json
  python3 tools/sql-function-benchmarks/sync_params.py cases.json
"""

import json
import re
import sys

BASE = "src/main/java/org/apache/flink/sql/benchmark/"
TARGETS = [
    (BASE + "SqlFunctionBenchmark.java", "FAST_CASES", lambda c: c["path"] != "Full matrix" and c["tier"] == "FAST"),
    (BASE + "SqlFunctionSlowBenchmark.java", "SLOW_CASES", lambda c: c["path"] != "Full matrix" and c["tier"] == "SLOW"),
    (BASE + "full/SqlFunctionMatrixBenchmark.java", "MATRIX_CASES", lambda c: c["path"] == "Full matrix"),
]


def main():
    with open(sys.argv[1]) as f:
        cases = json.load(f)
    for path, marker, keep in TARGETS:
        names = [c["name"] for c in cases if keep(c)]
        with open(path) as f:
            source = f.read()
        pattern = re.compile(r"(// %s_BEGIN\n)(.*?)(\s*// %s_END)" % (marker, marker), re.S)
        match = pattern.search(source)
        if not match:
            sys.exit("Markers %s_BEGIN/END not found in %s" % (marker, path))
        indent = re.search(r"\n([ \t]*)// %s_BEGIN" % marker, source).group(1)
        body = ",\n".join(indent + '"%s"' % n for n in names)
        source = source[: match.start(2)] + body + source[match.start(3):]
        with open(path, "w") as f:
            f.write(source)
        print("%s: %d cases" % (path, len(names)))


if __name__ == "__main__":
    main()
