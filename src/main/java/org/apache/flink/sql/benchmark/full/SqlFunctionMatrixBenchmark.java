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

package org.apache.flink.sql.benchmark.full;

import org.apache.flink.benchmark.BenchmarkBase;
import org.apache.flink.sql.benchmark.SqlFunctionCases;
import org.apache.flink.sql.benchmark.SqlFunctionContext;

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
 * One benchmark per built-in scalar function, for occasional full runs; not part of the nightly
 * set. Run it with one fork, {@code -f 1}, which takes about two hours.
 *
 * <p>The {@code name} values must match {@link SqlFunctionCases#MATRIX}; {@code
 * SqlFunctionCasesTest} checks that.
 */
public class SqlFunctionMatrixBenchmark extends BenchmarkBase {

    public static final int RECORDS = 2_000_000;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlFunctionMatrixBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    /** One query per case. */
    @State(Thread)
    public static class Query extends SqlFunctionContext {

        @Param({
            // MATRIX_CASES_BEGIN
            "PLUS",
            "MINUS",
            "TIMES",
            "DIVIDE",
            "MOD",
            "PERCENT_REMAINDER",
            "UNARY_MINUS",
            "UNARY_PLUS",
            "EQUALS",
            "NOT_EQUALS",
            "GREATER_THAN",
            "GREATER_THAN_OR_EQUAL",
            "LESS_THAN",
            "LESS_THAN_OR_EQUAL",
            "IS_NULL",
            "IS_NOT_NULL",
            "IS_UNKNOWN",
            "IS_NOT_UNKNOWN",
            "IS_TRUE",
            "IS_NOT_TRUE",
            "IS_FALSE",
            "IS_NOT_FALSE",
            "IS_DISTINCT_FROM",
            "IS_NOT_DISTINCT_FROM",
            "AND",
            "OR",
            "NOT",
            "BETWEEN",
            "NOT_BETWEEN",
            "IN",
            "NOT_IN",
            "AGG_DECIMAL_PLUS",
            "HIVE_AGG_DECIMAL_PLUS",
            "AGG_DECIMAL_MINUS",
            "CASE",
            "COALESCE",
            "IFNULL",
            "NULLIF",
            "IF",
            "GREATEST",
            "LEAST",
            "ARRAY_CONSTRUCTOR",
            "MAP_CONSTRUCTOR",
            "ROW_CONSTRUCTOR",
            "ITEM_ARRAY",
            "ITEM_MAP",
            "FIELD_ACCESS",
            "CARDINALITY",
            "ELEMENT",
            "CAST",
            "TRY_CAST",
            "CONCAT_OPERATOR",
            "CONCAT",
            "CONCAT_WS",
            "SUBSTRING",
            "SUBSTR",
            "LEFT",
            "RIGHT",
            "CHAR_LENGTH",
            "CHARACTER_LENGTH",
            "UPPER",
            "LOWER",
            "INITCAP",
            "POSITION",
            "LOCATE",
            "INSTR",
            "OVERLAY",
            "LPAD",
            "RPAD",
            "REPEAT",
            "REVERSE",
            "REPLACE",
            "SPLIT_INDEX",
            "TRIM",
            "LTRIM",
            "RTRIM",
            "BTRIM",
            "TRANSLATE",
            "ASCII",
            "CHR",
            "ENCODE",
            "DECODE",
            "FROM_BASE64",
            "TO_BASE64",
            "BIN",
            "HEX",
            "UNHEX",
            "IS_DECIMAL",
            "IS_DIGIT",
            "IS_ALPHA",
            "PARSE_URL",
            "URL_ENCODE",
            "URL_DECODE",
            "STR_TO_MAP",
            "SPLIT",
            "STARTSWITH",
            "ENDSWITH",
            "PRINTF",
            "ELT",
            "HASH_CODE",
            "INET_ATON",
            "INET_NTOA",
            "IS_VALID_UTF8",
            "MAKE_VALID_UTF8",
            "TYPEOF",
            "MD5",
            "SHA1",
            "SHA224",
            "SHA256",
            "SHA384",
            "SHA512",
            "SHA2",
            "LIKE",
            "LIKE_COLUMN_PATTERN",
            "NOT_LIKE",
            "SIMILAR_TO",
            "NOT_SIMILAR_TO",
            "REGEXP",
            "REGEXP_EXTRACT",
            "REGEXP_REPLACE",
            "REGEXP_COUNT",
            "REGEXP_EXTRACT_ALL",
            "REGEXP_INSTR",
            "REGEXP_SUBSTR",
            "ABS",
            "EXP",
            "LN",
            "LOG10",
            "LOG2",
            "LOG",
            "POWER",
            "SQRT",
            "SIN",
            "COS",
            "TAN",
            "COT",
            "ASIN",
            "ACOS",
            "ATAN",
            "ATAN2",
            "SINH",
            "COSH",
            "TANH",
            "DEGREES",
            "RADIANS",
            "SIGN",
            "ROUND",
            "TRUNCATE",
            "FLOOR",
            "CEIL",
            "RAND",
            "RAND_INTEGER",
            "IS_NAN",
            "YEAR",
            "QUARTER",
            "MONTH",
            "WEEK",
            "DAYOFYEAR",
            "DAYOFMONTH",
            "DAYOFWEEK",
            "HOUR",
            "MINUTE",
            "SECOND",
            "EXTRACT",
            "TIMESTAMPADD",
            "TIMESTAMPDIFF",
            "DATE_FORMAT",
            "TO_DATE",
            "TO_TIMESTAMP",
            "TO_TIMESTAMP_LTZ",
            "UNIX_TIMESTAMP",
            "FROM_UNIXTIME",
            "CONVERT_TZ",
            "OVERLAPS",
            "IS_JSON",
            "JSON_EXISTS",
            "JSON_VALUE",
            "JSON_QUERY",
            "JSON_OBJECT",
            "JSON_ARRAY",
            "JSON",
            "JSON_STRING",
            "JSON_QUOTE",
            "JSON_UNQUOTE",
            "JSON_LENGTH",
            "JSON_TYPE",
            "PARSE_JSON",
            "TRY_PARSE_JSON",
            "VARIANT_GET",
            "TRY_VARIANT_GET",
            "IS_VALID_VARIANT",
            "PARSE_XML",
            "TRY_PARSE_XML",
            "XML_STRING",
            "ARRAY_APPEND",
            "ARRAY_PREPEND",
            "ARRAY_CONTAINS",
            "ARRAY_POSITION",
            "ARRAY_REMOVE",
            "ARRAY_SORT",
            "ARRAY_DISTINCT",
            "ARRAY_REVERSE",
            "ARRAY_SLICE",
            "ARRAY_CONCAT",
            "ARRAY_UNION",
            "ARRAY_EXCEPT",
            "ARRAY_INTERSECT",
            "ARRAY_MAX",
            "ARRAY_MIN",
            "ARRAY_JOIN",
            "MAP_KEYS",
            "MAP_VALUES",
            "MAP_ENTRIES",
            "MAP_CONTAINS_KEY",
            "MAP_UNION",
            "MAP_FROM_ARRAYS",
            "MAP_FROM_ENTRIES",
            "OBJECT_OF",
            "OBJECT_UPDATE",
            "BITMAP_BUILD",
            "BITMAP_CARDINALITY",
            "BITMAP_AND",
            "BITMAP_ANDNOT",
            "BITMAP_OR",
            "BITMAP_XOR",
            "BITMAP_TO_ARRAY",
            "BITMAP_TO_BYTES",
            "BITMAP_FROM_BYTES",
            "BITMAP_TO_STRING"
            // MATRIX_CASES_END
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
