/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.sql.benchmark;

import org.apache.flink.benchmark.FlinkEnvironmentContext;
import org.apache.flink.sql.benchmark.SqlFunctionCases.Case;
import org.apache.flink.sql.benchmark.SqlFunctionCases.Check;
import org.apache.flink.sql.benchmark.SqlFunctionCases.Tier;
import org.apache.flink.sql.benchmark.full.SqlFunctionMatrixBenchmark;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.openjdk.jmh.annotations.Param;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Checks the benchmark cases against unmodified Flink: every nightly case returns the expected
 * values from Flink's own function tests, every case runs on the benchmark table without being
 * folded into a constant, the JMH parameter lists match the registry, and every built-in function
 * that {@code SHOW FUNCTIONS} lists has a case or a recorded exclusion.
 */
public class SqlFunctionCasesTest {

    private static FlinkEnvironmentContext context;
    private static StreamTableEnvironment tEnv;
    private static String poolId;

    @BeforeClass
    public static void setUp() throws Exception {
        context = new FlinkEnvironmentContext();
        context.setUp();
        tEnv = StreamTableEnvironment.create(context.env, EnvironmentSettings.inStreamingMode());
        poolId = UUID.randomUUID().toString();
        RowPools.register(poolId, BenchmarkTable.pool());
        tEnv.executeSql(BenchmarkTable.ddl(poolId, 64));
    }

    @AfterClass
    public static void tearDown() throws Exception {
        RowPools.remove(poolId);
        context.tearDown();
    }

    @Test
    public void nightlyCasesReturnExpectedValues() throws Exception {
        List<String> failures = new ArrayList<>();
        for (Case c : SqlFunctionCases.NIGHTLY) {
            if (c.checks.isEmpty()) {
                if (!c.name.equals("baseline")) {
                    failures.add(c.name + ": no checks");
                }
                continue;
            }
            List<Row> inputs = new ArrayList<>();
            for (Check check : c.checks) {
                inputs.add(BenchmarkTable.rowOf(check.input));
            }
            List<String> actual = collect(c.expression, inputs);
            for (int i = 0; i < c.checks.size(); i++) {
                String expected = c.checks.get(i).expected;
                if (!expected.equals(actual.get(i))) {
                    failures.add(
                            String.format(
                                    "%s: %s on %s returned %s, expected %s",
                                    c.name,
                                    c.expression,
                                    c.checks.get(i).input,
                                    actual.get(i),
                                    expected));
                }
            }
        }
        if (!failures.isEmpty()) {
            fail(String.join("\n", failures));
        }
    }

    @Test
    public void everyCaseRunsAndIsNotConstantFolded() {
        List<String> failures = new ArrayList<>();
        List<Case> all = new ArrayList<>(SqlFunctionCases.NIGHTLY);
        all.addAll(SqlFunctionCases.MATRIX);
        for (Case c : all) {
            try {
                String plan =
                        tEnv.explainSql(
                                "SELECT " + c.expression + " AS r FROM " + BenchmarkTable.NAME);
                String optimized = optimizedPlan(plan);
                if (!c.name.equals("baseline") && !referencesColumn(optimized)) {
                    failures.add(c.name + ": projection reads no column:\n" + optimized);
                }
                collectSample(c.expression);
            } catch (Throwable t) {
                failures.add(c.name + ": " + c.expression + " failed: " + rootCause(t));
            }
        }
        if (!failures.isEmpty()) {
            fail(String.join("\n", failures));
        }
    }

    @Test
    public void jmhParametersMatchRegistry() throws Exception {
        assertEquals(
                namesOf(SqlFunctionCases.NIGHTLY, Tier.FAST),
                params(SqlFunctionBenchmark.Query.class));
        assertEquals(
                namesOf(SqlFunctionCases.NIGHTLY, Tier.SLOW),
                params(SqlFunctionSlowBenchmark.Query.class));
        assertEquals(
                SqlFunctionCases.MATRIX.stream().map(c -> c.name).collect(Collectors.toList()),
                params(SqlFunctionMatrixBenchmark.Query.class));
    }

    @Test
    public void everyBuiltInFunctionHasACaseOrAnExclusion() throws Exception {
        Set<String> listed = new TreeSet<>();
        try (CloseableIterator<Row> it = tEnv.executeSql("SHOW FUNCTIONS").collect()) {
            while (it.hasNext()) {
                listed.add(String.valueOf(it.next().getField(0)).toUpperCase(Locale.ROOT));
            }
        }
        Set<String> covered = SqlFunctionCases.coveredFunctions();
        Set<String> missing = new TreeSet<>(listed);
        missing.removeAll(covered);
        missing.removeAll(SqlFunctionCases.EXCLUDED.keySet());
        assertTrue(
                "Built-in functions without a benchmark case or exclusion in SqlFunctionCases: "
                        + missing,
                missing.isEmpty());

        Set<String> stale = new TreeSet<>(SqlFunctionCases.EXCLUDED.keySet());
        stale.removeAll(listed);
        assertTrue(
                "Exclusions for functions SHOW FUNCTIONS no longer lists: " + stale,
                stale.isEmpty());
    }

    private static String rootCause(Throwable t) {
        Throwable cause = t;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        String message = String.valueOf(cause.getMessage()).split("\n")[0];
        return cause.getClass().getSimpleName() + ": " + message;
    }

    private static List<String> namesOf(List<Case> cases, Tier tier) {
        return cases.stream()
                .filter(c -> c.tier == tier)
                .map(c -> c.name)
                .collect(Collectors.toList());
    }

    private static List<String> params(Class<?> state) throws Exception {
        return Arrays.asList(state.getField("name").getAnnotation(Param.class).value());
    }

    /** The optimized physical plan section of an EXPLAIN result. */
    private static String optimizedPlan(String explain) {
        int start = explain.indexOf("== Optimized Physical Plan ==");
        int end = explain.indexOf("== Optimized Execution Plan ==");
        return start < 0 ? explain : explain.substring(start, end < 0 ? explain.length() : end);
    }

    /** A folded projection only has literals in its Calc; a live one names an input column. */
    private static boolean referencesColumn(String optimizedPlan) {
        for (String line : optimizedPlan.split("\n")) {
            if (line.contains("Calc(select=[")) {
                String select = line.substring(line.indexOf("select=["));
                for (String[] column : BenchmarkTable.COLUMNS) {
                    if (select.matches("(?s).*\\b" + column[0] + "\\b.*")) {
                        return true;
                    }
                }
                return false;
            }
        }
        // No Calc: the projection is a plain column reference pushed into the scan.
        return true;
    }

    private static void collectSample(String expression) throws Exception {
        try (CloseableIterator<Row> it =
                tEnv.sqlQuery("SELECT " + expression + " AS r FROM " + BenchmarkTable.NAME)
                        .execute()
                        .collect()) {
            int n = 0;
            while (it.hasNext()) {
                it.next();
                n++;
            }
            assertEquals(64, n);
        }
    }

    private static List<String> collect(String expression, List<Row> inputs) throws Exception {
        String id = UUID.randomUUID().toString();
        List<Row> pool = new ArrayList<>(inputs);
        int size = Integer.highestOneBit(Math.max(1, pool.size() - 1)) << 1;
        while (pool.size() < size) {
            pool.add(inputs.get(0));
        }
        RowPools.register(id, pool);
        StreamTableEnvironment checkEnv =
                StreamTableEnvironment.create(context.env, EnvironmentSettings.inStreamingMode());
        checkEnv.executeSql(BenchmarkTable.ddl(id, inputs.size()));
        List<String> out = new ArrayList<>();
        try (CloseableIterator<Row> it =
                checkEnv.sqlQuery("SELECT " + expression + " AS r FROM " + BenchmarkTable.NAME)
                        .execute()
                        .collect()) {
            while (it.hasNext()) {
                out.add(SqlFunctionCases.render(it.next().getField(0)));
            }
        } finally {
            RowPools.remove(id);
        }
        return out;
    }
}
