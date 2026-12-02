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

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The SQL function benchmark cases.
 *
 * <p>{@link #NIGHTLY} has one case per distinct execution path of the built-in scalar functions
 * (inlined code generation, runtime classes, helper families, casts), chosen from Flink's function
 * definitions and code generators rather than from the documentation. Functions that share a path
 * share a case. Each nightly case carries input/expected pairs, most of them taken from Flink's own
 * function tests, checked by {@code SqlFunctionCasesTest}.
 *
 * <p>{@link #MATRIX} has one case per built-in scalar function, for occasional full runs. {@link
 * #EXCLUDED} lists the functions {@code SHOW FUNCTIONS} returns that have no case, with the reason.
 *
 * <p>Every expression reads columns of {@link BenchmarkTable}, so the planner cannot fold it into a
 * constant.
 */
public final class SqlFunctionCases {

    /** Which benchmark class runs a nightly case, by cost per record. */
    public enum Tier {
        /** Up to roughly 100 ns per record: {@link SqlFunctionBenchmark}. */
        FAST,
        /** Above that: {@link SqlFunctionSlowBenchmark}. */
        SLOW
    }

    /** An input row (only the named columns set) and the expected result, rendered as text. */
    public static final class Check {
        public final Map<String, Object> input;
        public final String expected;

        Check(Map<String, Object> input, String expected) {
            this.input = input;
            this.expected = expected;
        }
    }

    /** One benchmark case. */
    public static final class Case {
        public final String name;
        public final String expression;
        public final String path;
        public final Tier tier;
        public final Set<String> functions;
        public final List<Check> checks = new ArrayList<>();

        Case(String name, String expression, String path, Tier tier, String... functions) {
            this.name = name;
            this.expression = expression;
            this.path = path;
            this.tier = tier;
            this.functions = new TreeSet<>(Arrays.asList(functions));
        }

        /** Adds a check; {@code columnsAndValues} alternates column names and values. */
        Case check(String expected, Object... columnsAndValues) {
            Map<String, Object> input = new LinkedHashMap<>();
            for (int i = 0; i < columnsAndValues.length; i += 2) {
                input.put((String) columnsAndValues[i], columnsAndValues[i + 1]);
            }
            checks.add(new Check(input, expected));
            return this;
        }
    }

    public static final List<Case> NIGHTLY = Collections.unmodifiableList(nightly());

    public static final List<Case> MATRIX = Collections.unmodifiableList(matrix());

    public static final Map<String, String> EXCLUDED = Collections.unmodifiableMap(excluded());

    private SqlFunctionCases() {}

    public static Case get(String name) {
        for (Case c : NIGHTLY) {
            if (c.name.equals(name)) {
                return c;
            }
        }
        for (Case c : MATRIX) {
            if (c.name.equals(name)) {
                return c;
            }
        }
        throw new IllegalArgumentException("Unknown case " + name);
    }

    /** Upper-case names of the functions some case calls. */
    public static Set<String> coveredFunctions() {
        Set<String> names = new TreeSet<>();
        for (Case c : NIGHTLY) {
            names.addAll(c.functions);
        }
        for (Case c : MATRIX) {
            names.addAll(c.functions);
        }
        return names;
    }

    /** Renders a collected value as text for comparison with {@link Check#expected}. */
    public static String render(Object value) {
        if (value instanceof Object[]) {
            return Arrays.deepToString((Object[]) value);
        }
        if (value instanceof byte[]) {
            StringBuilder sb = new StringBuilder();
            for (byte b : (byte[]) value) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        }
        return String.valueOf(value);
    }

    // ------------------------------------------------------------------------------------------
    // Nightly cases
    // ------------------------------------------------------------------------------------------

    private static List<Case> nightly() {
        List<Case> cases = new ArrayList<>();
        LocalDateTime ts = LocalDateTime.of(2000, 1, 31, 11, 22, 33, 123_000_000);

        cases.add(
                new Case(
                        "baseline",
                        "s",
                        "No function: the column is copied to the output row",
                        Tier.FAST));

        // Inline code generation: arithmetic, comparison, IN, time arithmetic.
        cases.add(
                new Case(
                                "arith_int",
                                "i * 3 + i2 - i3 % 7",
                                "Inline primitive arithmetic (ScalarOperatorGens)",
                                Tier.FAST,
                                "PLUS",
                                "MINUS",
                                "TIMES",
                                "MOD")
                        .check("32", "i", 10, "i2", 4, "i3", 9)
                        .check("-13", "i", -5, "i2", 0, "i3", -9));
        cases.add(
                new Case(
                                "arith_decimal",
                                "price * qty + price",
                                "DECIMAL arithmetic (DecimalDataUtils)",
                                Tier.FAST,
                                "PLUS",
                                "TIMES")
                        .check(
                                "6.00",
                                "price",
                                new BigDecimal("1.50"),
                                "qty",
                                new BigDecimal("3")));
        cases.add(
                new Case(
                                "compare_string",
                                "s = s2 OR s < s2",
                                "STRING comparison (BinaryStringData.equals/compareTo)",
                                Tier.FAST,
                                "EQUALS",
                                "LESSTHAN",
                                "OR")
                        .check("true", "s", "abc", "s2", "abd")
                        .check("false", "s", "b", "s2", "a"));
        cases.add(
                new Case(
                                "in_list",
                                "i IN (1, 5, 42, 77, 1000, 4096, 9999, 31337)",
                                "IN over literals: Sarg to SearchOperatorGen, reusable hash set",
                                Tier.FAST,
                                "IN")
                        .check("true", "i", 42)
                        .check("false", "i", 43));
        cases.add(
                new Case(
                                "extract_time_unit",
                                "HOUR(ts) * 60 + MINUTE(ts)",
                                "EXTRACT of time units, inline (ExtractCallGen)",
                                Tier.FAST,
                                "EXTRACT")
                        .check("682", "ts", ts));
        cases.add(
                new Case(
                                "timestampdiff_month",
                                "TIMESTAMPDIFF(MONTH, ts, ts2)",
                                "Temporal arithmetic after the Calcite rewrite (DateTimeUtils.subtractMonths)",
                                Tier.SLOW)
                        .check(
                                "6",
                                "ts",
                                LocalDateTime.of(2019, 9, 1, 0, 0),
                                "ts2",
                                LocalDateTime.of(2020, 3, 1, 0, 0)));

        // Conditionals and constructors.
        cases.add(
                new Case(
                                "case_chain",
                                caseChain(),
                                "CASE with 20 branches",
                                Tier.FAST,
                                "IFTHENELSE")
                        .check("b00", "i", -950_000)
                        .check("b10", "i", 0)
                        .check("b19", "i", 950_000));
        cases.add(
                new Case(
                                "coalesce",
                                "COALESCE(s_n, s)",
                                "COALESCE and IFNULL (generateCoalesce); s_n is 20% NULL",
                                Tier.FAST,
                                "COALESCE",
                                "IFNULL")
                        .check("value1", "s", "value1")
                        .check("value0", "s_n", "value0", "s", "value1"));
        cases.add(
                new Case(
                                "greatest",
                                "GREATEST(i, i2, i3)",
                                "GREATEST and LEAST (generateGreatestLeast)",
                                Tier.FAST,
                                "GREATEST",
                                "LEAST")
                        .check("7", "i", 3, "i2", 7, "i3", 5));
        cases.add(
                new Case(
                                "array_constructor",
                                "CARDINALITY(ARRAY[i, i2, i3]) + ARRAY[i, i2, i3][2]",
                                "ARRAY constructor written per row, element access, CARDINALITY",
                                Tier.FAST,
                                "ARRAY",
                                "AT",
                                "CARDINALITY")
                        .check("8", "i", 4, "i2", 5, "i3", 6));
        cases.add(
                new Case(
                                "map_get",
                                "m['k3']",
                                "MAP element access (generateMapGet, linear key scan)",
                                Tier.FAST,
                                "AT")
                        .check("7", "m", map("k1", 1, "k3", 7))
                        .check("null", "m", map("k1", 1)));

        // Casts: one rule per source and target type.
        cases.add(
                new Case(
                                "cast_string_to_int",
                                "CAST(s_int AS INT)",
                                "StringToNumericPrimitiveCastRule (BinaryStringDataUtil.toInt)",
                                Tier.FAST,
                                "CAST")
                        .check("123", "s_int", "123"));
        cases.add(
                new Case(
                                "cast_string_to_timestamp",
                                "CAST(s_ts AS TIMESTAMP(3))",
                                "StringToTimestampCastRule (BinaryStringDataUtil.toTimestamp)",
                                Tier.SLOW,
                                "CAST")
                        .check("2021-09-27T00:00", "s_ts", "2021-09-27")
                        .check("2021-09-27T12:34:56", "s_ts", "2021-09-27 12:34:56"));
        cases.add(
                new Case(
                                "try_cast_failing",
                                "TRY_CAST(s AS INT)",
                                "TRY_CAST on values that never parse: the cast rule plus a caught exception per row",
                                Tier.SLOW,
                                "TRY_CAST")
                        .check("null", "s", "Apache")
                        .check("123", "s", "123"));

        // String helpers.
        cases.add(
                new Case(
                                "substring_utf8",
                                "SUBSTRING(s_utf8, 2, 5)",
                                "SUBSTRING, SUBSTR, LEFT, RIGHT (BinaryStringDataUtil.substringSQL), on non-ASCII text",
                                Tier.FAST,
                                "SUBSTRING",
                                "SUBSTR")
                        .check("his i", "s_utf8", "This is a test String.")
                        .check("öüßé", "s_utf8", "äöüßé"));
        cases.add(
                new Case(
                                "upper_ascii",
                                "UPPER(s)",
                                "UPPER and LOWER, ASCII fast path (BinaryStringData.toUpperCase)",
                                Tier.FAST,
                                "UPPER",
                                "UPPERCASE")
                        .check("HELLO WORLD", "s", "Hello World"));
        cases.add(
                new Case(
                                "upper_non_ascii",
                                "UPPER(s_utf8)",
                                "UPPER on non-ASCII text: falls back to java.lang.String.toUpperCase",
                                Tier.SLOW,
                                "UPPER",
                                "UPPERCASE")
                        .check("ÄÖÜ ABC", "s_utf8", "äöü abc"));
        cases.add(
                new Case(
                                "concat_function",
                                "CONCAT(s, '-', s2)",
                                "CONCAT and CONCAT_WS on bytes (BinaryStringDataUtil.concat)",
                                Tier.FAST,
                                "CONCAT",
                                "CONCAT_WS")
                        .check("a-b", "s", "a", "s2", "b"));
        cases.add(
                new Case(
                                "concat_operator",
                                "s || s2",
                                "The || operator: decodes to java.lang.String and re-encodes (StringCallGen)",
                                Tier.FAST)
                        .check("Hello World!", "s", "Hello World", "s2", "!"));
        cases.add(
                new Case(
                                "trim",
                                "TRIM(s)",
                                "TRIM, LTRIM, RTRIM, BTRIM (BinaryStringDataUtil.trim)",
                                Tier.FAST,
                                "TRIM",
                                "BTRIM")
                        .check("abc", "s", "  abc  "));
        cases.add(
                new Case(
                                "replace",
                                "REPLACE(s, 'a', 'xy')",
                                "Helpers that decode to java.lang.String: REPLACE, LPAD, RPAD, REPEAT, OVERLAY, INITCAP",
                                Tier.FAST,
                                "REPLACE")
                        .check("bxynxynxy", "s", "banana"));
        cases.add(
                new Case(
                                "sha256",
                                "SHA256(s)",
                                "MD5 and SHA* with a reusable MessageDigest",
                                Tier.SLOW,
                                "SHA256")
                        .check(
                                "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
                                "s",
                                "test"));
        cases.add(
                new Case(
                                "parse_url",
                                "PARSE_URL(s_url, 'HOST')",
                                "PARSE_URL; every row has a different URL, so the 64-entry URL cache misses",
                                Tier.SLOW)
                        .check(
                                "flink.apache.org",
                                "s_url",
                                "http://userinfo@flink.apache.org/path?query=1#Ref"));

        // LIKE and regular expressions: the literal or column pattern picks the code path.
        cases.add(
                new Case(
                                "like_literal",
                                "s LIKE '%es%'",
                                "LIKE with a literal pattern: inlined contains check (LikeCallGen)",
                                Tier.FAST,
                                "LIKE")
                        .check("true", "s", "test")
                        .check("false", "s", "abc"));
        cases.add(
                new Case(
                                "like_column_pattern",
                                "s LIKE s_pat",
                                "LIKE with a column pattern: compiles a regex per row (SqlLikeUtils.like)",
                                Tier.SLOW,
                                "LIKE")
                        .check("true", "s", "test", "s_pat", "%es%")
                        .check("true", "s", "test", "s_pat", "t_st")
                        .check("false", "s", "test", "s_pat", "%x%"));
        cases.add(
                new Case(
                                "similar_to",
                                "s SIMILAR TO 'This (is)? a (test)+ Strin_*'",
                                "SIMILAR TO: translates and compiles the regex on every call",
                                Tier.SLOW,
                                "SIMILAR")
                        .check("true", "s", "This is a test String.")
                        .check("false", "s", "That is a test String."));
        cases.add(
                new Case(
                                "regexp_extract",
                                "REGEXP_EXTRACT(s_csv, '([a-z]+)-(\\d+)', 2)",
                                "REGEXP, REGEXP_EXTRACT, REGEXP_REPLACE: literal pattern compiled once at codegen",
                                Tier.SLOW,
                                "REGEXP_EXTRACT")
                        .check("123", "s_csv", "foo-123 bar-45"));
        cases.add(
                new Case(
                                "regexp_count",
                                "REGEXP_COUNT(s_csv, '[0-9]+')",
                                "REGEXP_COUNT, REGEXP_INSTR, REGEXP_SUBSTR, REGEXP_EXTRACT_ALL: runtime class, pattern from the thread-local cache",
                                Tier.SLOW,
                                "REGEXP_COUNT")
                        .check("2", "s_csv", "foo-123 bar-45"));

        // Math.
        cases.add(
                new Case(
                                "math_double",
                                "LN(d) + SIN(d) + SQRT(d)",
                                "java.lang.Math calls; SQRT is rewritten to POWER(d, 0.5 DECIMAL)",
                                Tier.FAST,
                                "LN",
                                "SIN",
                                "SQRT")
                        .check("1.8414709848078965", "d", 1.0));
        cases.add(
                new Case(
                                "round_double",
                                "ROUND(d, 2)",
                                "ROUND and TRUNCATE on DOUBLE (SqlFunctionUtils.sround, BigDecimal per row)",
                                Tier.SLOW,
                                "ROUND",
                                "TRUNCATE")
                        .check("12345.12", "d", 12345.12345));

        // Date and time helpers.
        cases.add(
                new Case(
                                "extract_date_unit",
                                "YEAR(ts) + MONTH(ts) + DAYOFMONTH(ts)",
                                "YEAR, MONTH, DAYOFMONTH and other date units (DateTimeUtils.extractFromDate)",
                                Tier.FAST,
                                "EXTRACT")
                        .check("2032", "ts", ts));
        cases.add(
                new Case(
                                "date_format",
                                "DATE_FORMAT(ts, 'yyyy-MM-dd HH:mm:ss')",
                                "DATE_FORMAT on TIMESTAMP (DateTimeUtils.formatTimestamp, cached formatter)",
                                Tier.SLOW)
                        .check(
                                "2018-03-14 01:02:03",
                                "ts",
                                LocalDateTime.of(2018, 3, 14, 1, 2, 3)));
        cases.add(
                new Case(
                                "to_timestamp",
                                "TO_TIMESTAMP(s_ts, 'yyyy-MM-dd HH:mm:ss')",
                                "TO_TIMESTAMP, TO_DATE, UNIX_TIMESTAMP(string) parsing (DateTimeUtils.parseTimestampData)",
                                Tier.SLOW)
                        .check("1970-01-01T08:01:40", "s_ts", "1970-01-01 08:01:40"));

        // JSON and VARIANT.
        cases.add(
                new Case(
                                "json_value",
                                "JSON_VALUE(s_json, '$.address.city')",
                                "JSON_VALUE and JSON_QUERY (SqlJsonUtils, one parse per input per record)",
                                Tier.SLOW,
                                "JSON_VALUE")
                        .check("Delft", "s_json", "{\"address\":{\"city\":\"Delft\"}}"));
        cases.add(
                new Case(
                                "json_value_x4",
                                "CONCAT(JSON_VALUE(s_json, '$.name'), JSON_VALUE(s_json, '$.address.city'), "
                                        + "JSON_VALUE(s_json, '$.address.zip'), JSON_VALUE(s_json, '$.id'))",
                                "Four JSON_VALUE calls on one column: the parse is shared (JsonParseReuse)",
                                Tier.SLOW,
                                "JSON_VALUE")
                        .check(
                                "abcDelft262617",
                                "s_json",
                                "{\"id\":17,\"name\":\"abc\",\"address\":{\"city\":\"Delft\",\"zip\":\"2626\"}}"));
        cases.add(
                new Case(
                                "json_object",
                                "JSON_OBJECT(KEY 'a' VALUE s, KEY 'b' VALUE i)",
                                "JSON_OBJECT and JSON_ARRAY construction (SqlJsonUtils.serializeJson)",
                                Tier.SLOW,
                                "JSON_OBJECT")
                        .check("{\"a\":\"x\",\"b\":1}", "s", "x", "i", 1));
        cases.add(
                new Case(
                                "variant_get",
                                "VARIANT_GET(PARSE_JSON(s_json), '$.id', 'INT')",
                                "PARSE_JSON to a BinaryVariant, then VARIANT_GET",
                                Tier.SLOW,
                                "PARSE_JSON",
                                "VARIANT_GET")
                        .check("17", "s_json", "{\"id\":17}"));

        // Runtime classes (BuiltInScalarFunction called from generated code).
        cases.add(
                new Case(
                                "startswith",
                                "STARTSWITH(s, 'ab')",
                                "Runtime-class call with a trivial body: the bridging cost of every such function",
                                Tier.FAST,
                                "STARTSWITH")
                        .check("true", "s", "abc")
                        .check("false", "s", "xbc"));
        cases.add(
                new Case(
                                "array_contains",
                                "ARRAY_CONTAINS(arr, i)",
                                "Array functions with a generated element comparison (ARRAY_CONTAINS, ARRAY_POSITION, ...)",
                                Tier.FAST,
                                "ARRAY_CONTAINS")
                        .check("true", "arr", new Integer[] {1, 2, 3}, "i", 2)
                        .check("false", "arr", new Integer[] {1, 2, 3}, "i", 4));
        cases.add(
                new Case(
                                "split",
                                "SPLIT(s_csv, ',')",
                                "SPLIT to ARRAY<STRING> (BinaryStringDataUtil.splitByWholeSeparatorPreserveAllTokens)",
                                Tier.SLOW,
                                "SPLIT")
                        .check("[123, 123, 23]", "s_csv", "123,123,23"));
        return cases;
    }

    /** {@code CASE WHEN i < -900000 THEN 'b00' ... ELSE 'b19' END}: 19 WHENs and an ELSE. */
    private static String caseChain() {
        StringBuilder sb = new StringBuilder("CASE");
        for (int k = 0; k < 19; k++) {
            sb.append(String.format(" WHEN i < %d THEN 'b%02d'", -900_000 + k * 100_000, k));
        }
        return sb.append(" ELSE 'b19' END").toString();
    }

    private static Map<String, Integer> map(Object... keysAndValues) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], (Integer) keysAndValues[i + 1]);
        }
        return map;
    }

    // ------------------------------------------------------------------------------------------
    // Full matrix
    // ------------------------------------------------------------------------------------------

    private static Case m(String name, String expression, String... listedNames) {
        return new Case(name, expression, "Full matrix", Tier.SLOW, listedNames);
    }

    private static List<Case> matrix() {
        List<Case> matrix = new ArrayList<>();
        // MATRIX_BEGIN
        // B: arithmetic, comparison, logic (inline codegen)
        matrix.add(m("PLUS", "i + i2", "PLUS"));
        matrix.add(m("MINUS", "i - i2", "MINUS"));
        matrix.add(m("TIMES", "i * i2", "TIMES"));
        matrix.add(m("DIVIDE", "i / 7", "DIVIDE"));
        matrix.add(m("MOD", "MOD(i, 7)", "MOD"));
        matrix.add(m("PERCENT_REMAINDER", "i % 7"));
        matrix.add(m("UNARY_MINUS", "-i", "MINUSPREFIX"));
        matrix.add(m("UNARY_PLUS", "+i"));
        matrix.add(m("EQUALS", "i = i2", "EQUALS"));
        matrix.add(m("NOT_EQUALS", "i <> i2", "NOTEQUALS"));
        matrix.add(m("GREATER_THAN", "i > i2", "GREATERTHAN"));
        matrix.add(m("GREATER_THAN_OR_EQUAL", "i >= i2", "GREATERTHANOREQUAL"));
        matrix.add(m("LESS_THAN", "i < i2", "LESSTHAN"));
        matrix.add(m("LESS_THAN_OR_EQUAL", "i <= i2", "LESSTHANOREQUAL"));
        matrix.add(m("IS_NULL", "s_n IS NULL", "ISNULL"));
        matrix.add(m("IS_NOT_NULL", "s_n IS NOT NULL", "ISNOTNULL"));
        matrix.add(m("IS_UNKNOWN", "(s_n = s) IS UNKNOWN"));
        matrix.add(m("IS_NOT_UNKNOWN", "(s_n = s) IS NOT UNKNOWN"));
        matrix.add(m("IS_TRUE", "b IS TRUE", "ISTRUE"));
        matrix.add(m("IS_NOT_TRUE", "b IS NOT TRUE", "ISNOTTRUE"));
        matrix.add(m("IS_FALSE", "b IS FALSE", "ISFALSE"));
        matrix.add(m("IS_NOT_FALSE", "b IS NOT FALSE", "ISNOTFALSE"));
        matrix.add(m("IS_DISTINCT_FROM", "s_n IS DISTINCT FROM s"));
        matrix.add(m("IS_NOT_DISTINCT_FROM", "s_n IS NOT DISTINCT FROM s"));
        matrix.add(m("AND", "b AND i > i2", "AND"));
        matrix.add(m("OR", "b OR i > i2", "OR"));
        matrix.add(m("NOT", "NOT b", "NOT"));
        matrix.add(m("BETWEEN", "i BETWEEN i2 AND i3", "BETWEEN"));
        matrix.add(m("NOT_BETWEEN", "i NOT BETWEEN i2 AND i3", "NOTBETWEEN"));
        matrix.add(m("IN", "i IN (1, 2, 3, 5, 8, 13, 21, 34)", "IN"));
        matrix.add(m("NOT_IN", "i NOT IN (1, 2, 3, 5, 8, 13, 21, 34)"));
        matrix.add(m("AGG_DECIMAL_PLUS", "AGG_DECIMAL_PLUS(price, qty)", "AGG_DECIMAL_PLUS"));
        matrix.add(
                m(
                        "HIVE_AGG_DECIMAL_PLUS",
                        "HIVE_AGG_DECIMAL_PLUS(price, qty)",
                        "HIVE_AGG_DECIMAL_PLUS"));
        matrix.add(m("AGG_DECIMAL_MINUS", "AGG_DECIMAL_MINUS(price, qty)", "AGG_DECIMAL_MINUS"));
        // E: conditionals, constructors, access
        matrix.add(
                m(
                        "CASE",
                        "CASE WHEN i < 0 THEN 'neg' WHEN i < 1000 THEN 'small' ELSE 'big' END",
                        "IFTHENELSE"));
        matrix.add(m("COALESCE", "COALESCE(s_n, s)", "COALESCE"));
        matrix.add(m("IFNULL", "IFNULL(s_n, s)", "IFNULL"));
        matrix.add(m("NULLIF", "NULLIF(i, i2)"));
        matrix.add(m("IF", "IF(b, s, s2)"));
        matrix.add(m("GREATEST", "GREATEST(i, i2, i3)", "GREATEST"));
        matrix.add(m("LEAST", "LEAST(i, i2, i3)", "LEAST"));
        matrix.add(m("ARRAY_CONSTRUCTOR", "ARRAY[i, i2, i3]", "ARRAY"));
        matrix.add(m("MAP_CONSTRUCTOR", "MAP['a', i, 'b', i2]", "MAP"));
        matrix.add(m("ROW_CONSTRUCTOR", "ROW(i, s)", "ROW"));
        matrix.add(m("ITEM_ARRAY", "arr[3]", "AT"));
        matrix.add(m("ITEM_MAP", "m['k3']"));
        matrix.add(m("FIELD_ACCESS", "(MAP_ENTRIES(m)[1]).`value`", "GET"));
        matrix.add(m("CARDINALITY", "CARDINALITY(arr)", "CARDINALITY"));
        matrix.add(m("ELEMENT", "ELEMENT(ARRAY[i])", "ELEMENT"));
        // D: casts
        matrix.add(m("CAST", "CAST(s_int AS INT)", "CAST"));
        matrix.add(m("TRY_CAST", "TRY_CAST(s AS INT)", "TRY_CAST"));
        // C: string
        matrix.add(m("CONCAT_OPERATOR", "s || s2"));
        matrix.add(m("CONCAT", "CONCAT(s, '-', s2)", "CONCAT"));
        matrix.add(m("CONCAT_WS", "CONCAT_WS('-', s, s2)", "CONCAT_WS"));
        matrix.add(m("SUBSTRING", "SUBSTRING(s FROM 2 FOR 5)", "SUBSTRING"));
        matrix.add(m("SUBSTR", "SUBSTR(s, 2, 5)", "SUBSTR"));
        matrix.add(m("LEFT", "LEFT(s, 5)", "LEFT"));
        matrix.add(m("RIGHT", "RIGHT(s, 5)", "RIGHT"));
        matrix.add(m("CHAR_LENGTH", "CHAR_LENGTH(s_utf8)", "CHARLENGTH"));
        matrix.add(m("CHARACTER_LENGTH", "CHARACTER_LENGTH(s_utf8)"));
        matrix.add(m("UPPER", "UPPER(s)", "UPPER", "UPPERCASE"));
        matrix.add(m("LOWER", "LOWER(s)", "LOWER", "LOWERCASE"));
        matrix.add(m("INITCAP", "INITCAP(s)", "INITCAP"));
        matrix.add(m("POSITION", "POSITION('a' IN s)", "POSITION"));
        matrix.add(m("LOCATE", "LOCATE('a', s)", "LOCATE"));
        matrix.add(m("INSTR", "INSTR(s, 'a')", "INSTR"));
        matrix.add(m("OVERLAY", "OVERLAY(s PLACING 'xyz' FROM 3 FOR 2)", "OVERLAY"));
        matrix.add(m("LPAD", "LPAD(s, 30, '*')", "LPAD"));
        matrix.add(m("RPAD", "RPAD(s, 30, '*')", "RPAD"));
        matrix.add(m("REPEAT", "REPEAT(s, 3)", "REPEAT"));
        matrix.add(m("REVERSE", "REVERSE(s)", "REVERSE"));
        matrix.add(m("REPLACE", "REPLACE(s, 'a', 'xy')", "REPLACE"));
        matrix.add(m("SPLIT_INDEX", "SPLIT_INDEX(s_csv, ',', 2)", "SPLITINDEX"));
        matrix.add(m("TRIM", "TRIM(s)", "TRIM"));
        matrix.add(m("LTRIM", "LTRIM(s)", "LTRIM"));
        matrix.add(m("RTRIM", "RTRIM(s)", "RTRIM"));
        matrix.add(m("BTRIM", "BTRIM(s)", "BTRIM"));
        matrix.add(m("TRANSLATE", "TRANSLATE(s, 'abc', 'xyz')", "TRANSLATE3"));
        matrix.add(m("ASCII", "ASCII(s)", "ASCII"));
        matrix.add(m("CHR", "CHR(ABS(i))", "CHR"));
        matrix.add(m("ENCODE", "ENCODE(s, 'UTF-8')", "ENCODE"));
        matrix.add(m("DECODE", "DECODE(bin, 'UTF-8')", "DECODE"));
        matrix.add(m("FROM_BASE64", "FROM_BASE64(s_b64)", "FROMBASE64"));
        matrix.add(m("TO_BASE64", "TO_BASE64(s)", "TOBASE64"));
        matrix.add(m("BIN", "BIN(l)", "BIN"));
        matrix.add(m("HEX", "HEX(s)", "HEX"));
        matrix.add(m("UNHEX", "UNHEX(s_hex)", "UNHEX"));
        matrix.add(m("IS_DECIMAL", "IS_DECIMAL(s_dec)"));
        matrix.add(m("IS_DIGIT", "IS_DIGIT(s_int)"));
        matrix.add(m("IS_ALPHA", "IS_ALPHA(s)"));
        matrix.add(m("PARSE_URL", "PARSE_URL(s_url, 'HOST')", "PARSEURL"));
        matrix.add(m("URL_ENCODE", "URL_ENCODE(s_url)", "URL_ENCODE"));
        matrix.add(m("URL_DECODE", "URL_DECODE(s_url)", "URL_DECODE"));
        matrix.add(m("STR_TO_MAP", "STR_TO_MAP(s_csv, ',', '-')", "STRTOMAP"));
        matrix.add(m("SPLIT", "SPLIT(s_csv, ',')", "SPLIT"));
        matrix.add(m("STARTSWITH", "STARTSWITH(s, 'ab')", "STARTSWITH"));
        matrix.add(m("ENDSWITH", "ENDSWITH(s, 'yz')", "ENDSWITH"));
        matrix.add(m("PRINTF", "PRINTF('%s-%d', s, i)", "PRINTF"));
        matrix.add(m("ELT", "ELT(2, s, s2, s_utf8)", "ELT"));
        matrix.add(m("HASH_CODE", "HASH_CODE(s)"));
        matrix.add(m("INET_ATON", "INET_ATON(s_ip)", "INET_ATON"));
        matrix.add(m("INET_NTOA", "INET_NTOA(l)", "INET_NTOA"));
        matrix.add(m("IS_VALID_UTF8", "IS_VALID_UTF8(bin)", "IS_VALID_UTF8"));
        matrix.add(m("MAKE_VALID_UTF8", "MAKE_VALID_UTF8(bin)", "MAKE_VALID_UTF8"));
        matrix.add(m("TYPEOF", "TYPEOF(s)", "TYPEOF"));
        // C: hashing
        matrix.add(m("MD5", "MD5(s)", "MD5"));
        matrix.add(m("SHA1", "SHA1(s)", "SHA1"));
        matrix.add(m("SHA224", "SHA224(s)", "SHA224"));
        matrix.add(m("SHA256", "SHA256(s)", "SHA256"));
        matrix.add(m("SHA384", "SHA384(s)", "SHA384"));
        matrix.add(m("SHA512", "SHA512(s)", "SHA512"));
        matrix.add(m("SHA2", "SHA2(s, 256)", "SHA2"));
        // C: LIKE, SIMILAR TO, regex
        matrix.add(m("LIKE", "s LIKE '%ab%'", "LIKE"));
        matrix.add(m("LIKE_COLUMN_PATTERN", "s LIKE s_pat"));
        matrix.add(m("NOT_LIKE", "s NOT LIKE '%ab%'"));
        matrix.add(m("SIMILAR_TO", "s SIMILAR TO '[a-z]+%'", "SIMILAR"));
        matrix.add(m("NOT_SIMILAR_TO", "s NOT SIMILAR TO '[a-z]+%'"));
        matrix.add(m("REGEXP", "REGEXP(s, '[0-9]+')", "REGEXP"));
        matrix.add(
                m(
                        "REGEXP_EXTRACT",
                        "REGEXP_EXTRACT(s_csv, '([a-z]+)-(\\d+)', 2)",
                        "REGEXP_EXTRACT"));
        matrix.add(m("REGEXP_REPLACE", "REGEXP_REPLACE(s, '[0-9]', '#')", "REGEXP_REPLACE"));
        matrix.add(m("REGEXP_COUNT", "REGEXP_COUNT(s, '[0-9]')", "REGEXP_COUNT"));
        matrix.add(
                m(
                        "REGEXP_EXTRACT_ALL",
                        "REGEXP_EXTRACT_ALL(s_csv, '([a-z]+)-(\\d+)', 1)",
                        "REGEXP_EXTRACT_ALL"));
        matrix.add(m("REGEXP_INSTR", "REGEXP_INSTR(s, '[0-9]+')", "REGEXP_INSTR"));
        matrix.add(m("REGEXP_SUBSTR", "REGEXP_SUBSTR(s, '[0-9]+')", "REGEXP_SUBSTR"));
        // C: math
        matrix.add(m("ABS", "ABS(i)", "ABS"));
        matrix.add(m("EXP", "EXP(d)", "EXP"));
        matrix.add(m("LN", "LN(d)", "LN"));
        matrix.add(m("LOG10", "LOG10(d)", "LOG10"));
        matrix.add(m("LOG2", "LOG2(d)", "LOG2"));
        matrix.add(m("LOG", "LOG(2, d)", "LOG"));
        matrix.add(m("POWER", "POWER(d, 2)", "POWER"));
        matrix.add(m("SQRT", "SQRT(d)", "SQRT"));
        matrix.add(m("SIN", "SIN(d)", "SIN"));
        matrix.add(m("COS", "COS(d)", "COS"));
        matrix.add(m("TAN", "TAN(d)", "TAN"));
        matrix.add(m("COT", "COT(d)", "COT"));
        matrix.add(m("ASIN", "ASIN(d / 1000)", "ASIN"));
        matrix.add(m("ACOS", "ACOS(d / 1000)", "ACOS"));
        matrix.add(m("ATAN", "ATAN(d)", "ATAN"));
        matrix.add(m("ATAN2", "ATAN2(d, i)", "ATAN2"));
        matrix.add(m("SINH", "SINH(d / 1000)", "SINH"));
        matrix.add(m("COSH", "COSH(d / 1000)", "COSH"));
        matrix.add(m("TANH", "TANH(d)", "TANH"));
        matrix.add(m("DEGREES", "DEGREES(d)", "DEGREES"));
        matrix.add(m("RADIANS", "RADIANS(d)", "RADIANS"));
        matrix.add(m("SIGN", "SIGN(i)", "SIGN"));
        matrix.add(m("ROUND", "ROUND(d, 2)", "ROUND"));
        matrix.add(m("TRUNCATE", "TRUNCATE(d, 2)", "TRUNCATE"));
        matrix.add(m("FLOOR", "FLOOR(d)", "FLOOR"));
        matrix.add(m("CEIL", "CEIL(d)", "CEIL"));
        matrix.add(m("RAND", "RAND(i)", "RAND"));
        matrix.add(m("RAND_INTEGER", "RAND_INTEGER(i, 100)", "RANDINTEGER"));
        matrix.add(m("IS_NAN", "IS_NAN(d)", "IS_NAN"));
        // C/B: date and time
        matrix.add(m("YEAR", "YEAR(ts)"));
        matrix.add(m("QUARTER", "QUARTER(ts)"));
        matrix.add(m("MONTH", "MONTH(ts)"));
        matrix.add(m("WEEK", "WEEK(ts)"));
        matrix.add(m("DAYOFYEAR", "DAYOFYEAR(ts)"));
        matrix.add(m("DAYOFMONTH", "DAYOFMONTH(ts)"));
        matrix.add(m("DAYOFWEEK", "DAYOFWEEK(ts)"));
        matrix.add(m("HOUR", "HOUR(ts)"));
        matrix.add(m("MINUTE", "MINUTE(ts)"));
        matrix.add(m("SECOND", "SECOND(ts)"));
        matrix.add(m("EXTRACT", "EXTRACT(DAY FROM ts)", "EXTRACT"));
        matrix.add(m("TIMESTAMPADD", "TIMESTAMPADD(MINUTE, i, ts)"));
        matrix.add(m("TIMESTAMPDIFF", "TIMESTAMPDIFF(MINUTE, ts, ts2)", "TIMESTAMPDIFF"));
        matrix.add(m("DATE_FORMAT", "DATE_FORMAT(ts, 'yyyy-MM-dd HH:mm:ss')", "DATEFORMAT"));
        matrix.add(m("TO_DATE", "TO_DATE(s_date)", "TODATE"));
        matrix.add(m("TO_TIMESTAMP", "TO_TIMESTAMP(s_ts)", "TOTIMESTAMP"));
        matrix.add(m("TO_TIMESTAMP_LTZ", "TO_TIMESTAMP_LTZ(l, 0)", "TO_TIMESTAMP_LTZ"));
        matrix.add(m("UNIX_TIMESTAMP", "UNIX_TIMESTAMP(s_ts)", "UNIXTIMESTAMP"));
        matrix.add(m("FROM_UNIXTIME", "FROM_UNIXTIME(l)", "FROMUNIXTIME"));
        matrix.add(m("CONVERT_TZ", "CONVERT_TZ(s_ts, 'UTC', 'Asia/Shanghai')", "CONVERTTZ"));
        matrix.add(
                m("OVERLAPS", "(ts, ts2) OVERLAPS (ts2, INTERVAL '1' HOUR)", "TEMPORALOVERLAPS"));
        // C: JSON
        matrix.add(m("IS_JSON", "s_json IS JSON", "IS_JSON"));
        matrix.add(m("JSON_EXISTS", "JSON_EXISTS(s_json, '$.address.city')", "JSON_EXISTS"));
        matrix.add(m("JSON_VALUE", "JSON_VALUE(s_json, '$.name')", "JSON_VALUE"));
        matrix.add(m("JSON_QUERY", "JSON_QUERY(s_json, '$.tags')", "JSON_QUERY"));
        matrix.add(
                m("JSON_OBJECT", "JSON_OBJECT(KEY 'a' VALUE s, KEY 'b' VALUE i)", "JSON_OBJECT"));
        matrix.add(m("JSON_ARRAY", "JSON_ARRAY(s, i)", "JSON_ARRAY"));
        matrix.add(m("JSON", "JSON_ARRAY(JSON(s_json))", "JSON"));
        matrix.add(m("JSON_STRING", "JSON_STRING(s)", "JSON_STRING"));
        matrix.add(m("JSON_QUOTE", "JSON_QUOTE(s)", "JSON_QUOTE"));
        matrix.add(m("JSON_UNQUOTE", "JSON_UNQUOTE(JSON_QUERY(s_json, '$.name'))", "JSON_UNQUOTE"));
        matrix.add(m("JSON_LENGTH", "JSON_LENGTH(s_json)", "JSON_LENGTH"));
        matrix.add(m("JSON_TYPE", "JSON_TYPE(s_json)", "JSON_TYPE"));
        // C/A: VARIANT and XML
        matrix.add(m("PARSE_JSON", "PARSE_JSON(s_json)", "PARSE_JSON"));
        matrix.add(m("TRY_PARSE_JSON", "TRY_PARSE_JSON(s_json)", "TRY_PARSE_JSON"));
        matrix.add(
                m("VARIANT_GET", "VARIANT_GET(PARSE_JSON(s_json), '$.id', 'INT')", "VARIANT_GET"));
        matrix.add(
                m(
                        "TRY_VARIANT_GET",
                        "TRY_VARIANT_GET(PARSE_JSON(s_json), '$.id', 'INT')",
                        "TRY_VARIANT_GET"));
        matrix.add(
                m("IS_VALID_VARIANT", "IS_VALID_VARIANT(PARSE_JSON(s_json))", "IS_VALID_VARIANT"));
        matrix.add(m("PARSE_XML", "PARSE_XML(s_xml)", "PARSE_XML"));
        matrix.add(m("TRY_PARSE_XML", "TRY_PARSE_XML(s_xml)", "TRY_PARSE_XML"));
        matrix.add(m("XML_STRING", "XML_STRING(PARSE_XML(s_xml))", "XML_STRING"));
        // A: arrays and maps
        matrix.add(m("ARRAY_APPEND", "ARRAY_APPEND(arr, i)", "ARRAY_APPEND"));
        matrix.add(m("ARRAY_PREPEND", "ARRAY_PREPEND(arr, i)", "ARRAY_PREPEND"));
        matrix.add(m("ARRAY_CONTAINS", "ARRAY_CONTAINS(arr, i)", "ARRAY_CONTAINS"));
        matrix.add(m("ARRAY_POSITION", "ARRAY_POSITION(arr, i)", "ARRAY_POSITION"));
        matrix.add(m("ARRAY_REMOVE", "ARRAY_REMOVE(arr, i)", "ARRAY_REMOVE"));
        matrix.add(m("ARRAY_SORT", "ARRAY_SORT(arr)", "ARRAY_SORT"));
        matrix.add(m("ARRAY_DISTINCT", "ARRAY_DISTINCT(arr)", "ARRAY_DISTINCT"));
        matrix.add(m("ARRAY_REVERSE", "ARRAY_REVERSE(arr)", "ARRAY_REVERSE"));
        matrix.add(m("ARRAY_SLICE", "ARRAY_SLICE(arr, 2, 5)", "ARRAY_SLICE"));
        matrix.add(m("ARRAY_CONCAT", "ARRAY_CONCAT(arr, arr)", "ARRAY_CONCAT"));
        matrix.add(m("ARRAY_UNION", "ARRAY_UNION(arr, ARRAY[1, 2, 3, 4])", "ARRAY_UNION"));
        matrix.add(m("ARRAY_EXCEPT", "ARRAY_EXCEPT(arr, ARRAY[1, 2, 3, 4])", "ARRAY_EXCEPT"));
        matrix.add(
                m("ARRAY_INTERSECT", "ARRAY_INTERSECT(arr, ARRAY[1, 2, 3, 4])", "ARRAY_INTERSECT"));
        matrix.add(m("ARRAY_MAX", "ARRAY_MAX(arr)", "ARRAY_MAX"));
        matrix.add(m("ARRAY_MIN", "ARRAY_MIN(arr)", "ARRAY_MIN"));
        matrix.add(m("ARRAY_JOIN", "ARRAY_JOIN(arr_s, ',')", "ARRAY_JOIN"));
        matrix.add(m("MAP_KEYS", "MAP_KEYS(m)", "MAP_KEYS"));
        matrix.add(m("MAP_VALUES", "MAP_VALUES(m)", "MAP_VALUES"));
        matrix.add(m("MAP_ENTRIES", "MAP_ENTRIES(m)", "MAP_ENTRIES"));
        matrix.add(m("MAP_CONTAINS_KEY", "MAP_CONTAINS_KEY(m, 'k3')", "MAP_CONTAINS_KEY"));
        matrix.add(m("MAP_UNION", "MAP_UNION(m, MAP['k0', i])", "MAP_UNION"));
        matrix.add(m("MAP_FROM_ARRAYS", "MAP_FROM_ARRAYS(arr_s, arr)", "MAP_FROM_ARRAYS"));
        matrix.add(
                m(
                        "MAP_FROM_ENTRIES",
                        "MAP_FROM_ENTRIES(ARRAY[ROW(s, i), ROW(s2, i2)])",
                        "MAP_FROM_ENTRIES"));
        // A: structured types
        matrix.add(m("OBJECT_OF", "OBJECT_OF('com.example.Bench', 'a', i, 'b', s)", "OBJECT_OF"));
        matrix.add(
                m(
                        "OBJECT_UPDATE",
                        "OBJECT_UPDATE(OBJECT_OF('com.example.Bench', 'a', i, 'b', s), 'b', s2)",
                        "OBJECT_UPDATE"));
        // A: bitmaps (BITMAP_BUILD(arr) as input)
        matrix.add(m("BITMAP_BUILD", "BITMAP_BUILD(arr)", "BITMAP_BUILD"));
        matrix.add(
                m(
                        "BITMAP_CARDINALITY",
                        "BITMAP_CARDINALITY(BITMAP_BUILD(arr))",
                        "BITMAP_CARDINALITY"));
        matrix.add(
                m(
                        "BITMAP_AND",
                        "BITMAP_AND(BITMAP_BUILD(arr), BITMAP_BUILD(ARRAY[1, 2, 3, 4]))",
                        "BITMAP_AND"));
        matrix.add(
                m(
                        "BITMAP_ANDNOT",
                        "BITMAP_ANDNOT(BITMAP_BUILD(arr), BITMAP_BUILD(ARRAY[1, 2, 3, 4]))",
                        "BITMAP_ANDNOT"));
        matrix.add(
                m(
                        "BITMAP_OR",
                        "BITMAP_OR(BITMAP_BUILD(arr), BITMAP_BUILD(ARRAY[1, 2, 3, 4]))",
                        "BITMAP_OR"));
        matrix.add(
                m(
                        "BITMAP_XOR",
                        "BITMAP_XOR(BITMAP_BUILD(arr), BITMAP_BUILD(ARRAY[1, 2, 3, 4]))",
                        "BITMAP_XOR"));
        matrix.add(m("BITMAP_TO_ARRAY", "BITMAP_TO_ARRAY(BITMAP_BUILD(arr))", "BITMAP_TO_ARRAY"));
        matrix.add(m("BITMAP_TO_BYTES", "BITMAP_TO_BYTES(BITMAP_BUILD(arr))", "BITMAP_TO_BYTES"));
        matrix.add(
                m(
                        "BITMAP_FROM_BYTES",
                        "BITMAP_FROM_BYTES(BITMAP_TO_BYTES(BITMAP_BUILD(arr)))",
                        "BITMAP_FROM_BYTES"));
        matrix.add(
                m("BITMAP_TO_STRING", "BITMAP_TO_STRING(BITMAP_BUILD(arr))", "BITMAP_TO_STRING"));
        // MATRIX_END
        return matrix;
    }

    private static Map<String, String> excluded() {
        Map<String, String> excluded = new LinkedHashMap<>();
        // EXCLUDED_BEGIN
        excluded.put("ARRAY_AGG", "aggregate");
        excluded.put("AS", "Table API only (alias), not SQL-callable");
        excluded.put("ASC", "sort-order keyword");
        excluded.put("ASSIGNMENT", "Table API only (named argument), not SQL-callable");
        excluded.put("AVG", "aggregate");
        excluded.put("BITMAP_AND_AGG", "aggregate");
        excluded.put("BITMAP_AND_CARDINALITY_AGG", "aggregate");
        excluded.put("BITMAP_BUILD_AGG", "aggregate");
        excluded.put("BITMAP_BUILD_CARDINALITY_AGG", "aggregate");
        excluded.put("BITMAP_OR_AGG", "aggregate");
        excluded.put("BITMAP_OR_CARDINALITY_AGG", "aggregate");
        excluded.put("BITMAP_XOR_AGG", "aggregate");
        excluded.put("BITMAP_XOR_CARDINALITY_AGG", "aggregate");
        excluded.put("COLLECT", "aggregate");
        excluded.put("COUNT", "aggregate");
        excluded.put("CURRENTDATABASE", "no arguments; reads the session catalog");
        excluded.put("CURRENTDATE", "reads the clock");
        excluded.put("CURRENTROWTIMESTAMP", "reads the clock");
        excluded.put("CURRENTTIME", "reads the clock");
        excluded.put("CURRENTTIMESTAMP", "reads the clock");
        excluded.put("CURRENT_WATERMARK", "needs a rowtime attribute; t declares no watermark");
        excluded.put("DEDUPLICATE", "table function (PTF)");
        excluded.put("DEFAULT", "Table API only (default argument marker)");
        excluded.put("DESC", "sort-order keyword");
        excluded.put("DISTINCT", "Table API only (distinct aggregate modifier)");
        excluded.put("E", "no arguments; constant, folded");
        excluded.put("END", "Table API only (window property)");
        excluded.put("FIRST_VALUE", "aggregate");
        excluded.put("FLATTEN", "Table API only (composite flattening)");
        excluded.put("FROM_CHANGELOG", "table function (PTF)");
        excluded.put("JSON_ARRAYAGG_ABSENT_ON_NULL", "aggregate");
        excluded.put("JSON_ARRAYAGG_NULL_ON_NULL", "aggregate");
        excluded.put("JSON_OBJECTAGG_ABSENT_ON_NULL", "aggregate");
        excluded.put("JSON_OBJECTAGG_NULL_ON_NULL", "aggregate");
        excluded.put("LAG", "window (OVER) function");
        excluded.put("LAST_VALUE", "aggregate");
        excluded.put("LEAD", "window (OVER) function");
        excluded.put("LISTAGG", "aggregate");
        excluded.put("LOCALTIME", "reads the clock");
        excluded.put("LOCALTIMESTAMP", "reads the clock");
        excluded.put("MAX", "aggregate");
        excluded.put("MIN", "aggregate");
        excluded.put("ML_PREDICT", "table function (PTF)");
        excluded.put("NOW", "reads the clock");
        excluded.put("OVER", "Table API only (over window)");
        excluded.put("PERCENTILE", "aggregate");
        excluded.put("PI", "no arguments; constant, folded");
        excluded.put("PROCTIME", "reads the clock (processing-time attribute)");
        excluded.put("RANGETO", "Table API only (column range)");
        excluded.put("REINTERPRETCAST", "Table API only (internal cast)");
        excluded.put("ROWTIME", "Table API only (window/rowtime property)");
        excluded.put("SNAPSHOT", "table function (PTF)");
        excluded.put("SOURCE_WATERMARK", "only valid inside a WATERMARK FOR clause");
        excluded.put("START", "Table API only (window property)");
        excluded.put("STDDEVPOP", "aggregate");
        excluded.put("STDDEVSAMP", "aggregate");
        excluded.put("STREAMRECORDTIMESTAMP", "Table API only; reads the record timestamp");
        excluded.put("SUM", "aggregate");
        excluded.put("SUM0", "aggregate");
        excluded.put("TO_APPEND", "table function (PTF)");
        excluded.put("TO_CHANGELOG", "table function (PTF)");
        excluded.put("UUID", "no arguments; non-deterministic generator");
        excluded.put("UUID_V4", "no arguments; non-deterministic generator");
        excluded.put("UUID_V7", "no arguments; non-deterministic generator");
        excluded.put("VARPOP", "aggregate");
        excluded.put("VARSAMP", "aggregate");
        excluded.put("WITHCOLUMNS", "Table API only (column selection)");
        excluded.put("WITHOUTCOLUMNS", "Table API only (column selection)");
        // EXCLUDED_END
        return excluded;
    }

    // ------------------------------------------------------------------------------------------
    // Case list for the results page
    // ------------------------------------------------------------------------------------------

    /** Prints the cases as JSON, for the results page and the job summary. */
    public static void main(String[] args) {
        StringBuilder sb = new StringBuilder("[\n");
        List<Case> all = new ArrayList<>(NIGHTLY);
        all.addAll(MATRIX);
        for (int i = 0; i < all.size(); i++) {
            Case c = all.get(i);
            sb.append("  {\"name\": ")
                    .append(json(c.name))
                    .append(", \"expression\": ")
                    .append(json(c.expression))
                    .append(", \"path\": ")
                    .append(json(c.path))
                    .append(", \"tier\": ")
                    .append(json(c.tier.name()))
                    .append(", \"functions\": [");
            int j = 0;
            for (String f : c.functions) {
                sb.append(j++ > 0 ? ", " : "").append(json(f));
            }
            sb.append("]}").append(i < all.size() - 1 ? ",\n" : "\n");
        }
        System.out.print(sb.append("]\n"));
    }

    private static String json(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (char ch : s.toCharArray()) {
            switch (ch) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                default:
                    if (ch < 0x20) {
                        sb.append(String.format("\\u%04x", (int) ch));
                    } else {
                        sb.append(ch);
                    }
            }
        }
        return sb.append('"').toString();
    }
}
