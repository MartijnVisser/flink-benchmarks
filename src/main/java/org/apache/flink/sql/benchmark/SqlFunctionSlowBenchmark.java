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

import org.apache.flink.benchmark.BenchmarkBase;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import static org.openjdk.jmh.annotations.Scope.Thread;

/**
 * Nightly benchmarks of the more expensive built-in SQL functions (roughly 100 ns per record or
 * more), with fewer records per invocation so an invocation stays under a second. See {@link
 * SqlFunctionBenchmark}.
 *
 * <p>The {@code name} values must match the {@link SqlFunctionCases.Tier#SLOW} cases; {@code
 * SqlFunctionCasesTest} checks that.
 */
public class SqlFunctionSlowBenchmark extends BenchmarkBase {

    public static final int RECORDS = 1_000_000;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlFunctionSlowBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    /** One query per case. */
    @State(Thread)
    public static class Query extends SqlFunctionContext {

        @Param({
            // SLOW_CASES_BEGIN
            "timestampdiff_month",
            "cast_string_to_timestamp",
            "try_cast_failing",
            "upper_non_ascii",
            "sha256",
            "parse_url",
            "like_column_pattern",
            "similar_to",
            "regexp_extract",
            "regexp_count",
            "round_double",
            "date_format",
            "to_timestamp",
            "json_value",
            "json_value_x4",
            "json_object",
            "variant_get",
            "split"
            // SLOW_CASES_END
        })
        public String name;

        @Setup
        public void prepare() {
            setUpQuery(SqlFunctionCases.get(name).expression, RECORDS);
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS)
    public void function(Query query) throws Exception {
        query.execute();
    }
}
