# SQL function benchmarks

Nightly benchmarks of Flink's built-in SQL functions against the latest unmodified Flink snapshot,
run on a standard GitHub-hosted runner and published as charts on the repository's GitHub Pages.

## What is measured

Each case runs `SELECT <expression> FROM t` as a bounded job into a `blackhole` sink, through the
public Table API only. `t` is a wide table of 4,096 fixed rows (`BenchmarkTable`), served by the
`pooled-rows` connector in binary row format, so the per-record cost is a pool lookup, the
generated projection and the sink call. The `baseline` case copies a column unchanged and
measures everything except a function.

The cases are in `SqlFunctionCases`:

- **Nightly** (`SqlFunctionBenchmark`, `SqlFunctionSlowBenchmark`): one case per distinct execution
  path of the built-in scalar functions, picked from Flink's function definitions and code
  generators. Functions on the same path share a case. Every nightly case is checked against
  input/expected pairs, most of them taken from Flink's own function tests.
- **Full matrix** (`full.SqlFunctionMatrixBenchmark`): one case per built-in scalar function, for
  occasional runs (about two hours with `-f 1`).

`SqlFunctionCasesTest` checks the expected values, that no case is folded into a constant by the
planner, that the JMH parameter lists match the registry, and that every function `SHOW FUNCTIONS`
returns has a case or a recorded exclusion.

## Running locally

```
mvn package -DskipTests
java --add-opens java.base/java.util=ALL-UNNAMED -jar target/benchmarks.jar \
  -r 1 -w 1 -prof gc 'org\.apache\.flink\.sql\.benchmark\.SqlFunction(Slow)?Benchmark'
```

After changing the cases, regenerate the JMH parameter lists:

```
java -cp target/benchmarks.jar org.apache.flink.sql.benchmark.SqlFunctionCases > cases.json
python3 tools/sql-function-benchmarks/sync_params.py cases.json
```

## The workflow

`.github/workflows/sql-function-benchmarks.yml` runs nightly at 03:30 UTC (after the snapshot
deploy) and on demand. It only runs in a repository where the variable `SQL_FUNCTION_BENCHMARKS`
is `true`, and GitHub only schedules workflows from the default branch.

Each run:

1. Builds against the latest snapshot.
2. Checks that all Flink artifacts come from one snapshot.
3. Runs `SqlFunctionCasesTest`; a failure is reported but does not stop the run.
4. Runs the nightly cases.
5. Appends the results to the `gh-pages` branch with `record_results.py`.

The run also posts a table to the job summary. The `gh-pages` branch holds:

- `index.html`: the charts (`site/index.html`).
- `data/history.json`: one entry per run, with the Flink commit, snapshot version, runner CPU model,
  JDK, and per case the time per record, its confidence interval and the bytes allocated per
  record.
- `data/raw/`: the JMH JSON of every run.
- `data/otava/`: one CSV per case, plus `otava.yaml`, for
  [Apache Otava](https://otava.apache.org/) change point detection. From 10 runs on, the workflow
  runs `otava analyze` and adds the result to the job summary.

GitHub-hosted runners differ from run to run. The history records the CPU model of every run and
the charts mark it, so steps caused by a different machine can be told apart from changes in
Flink.
