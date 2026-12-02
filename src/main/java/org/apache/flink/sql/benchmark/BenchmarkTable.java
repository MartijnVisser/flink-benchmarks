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

import org.apache.flink.types.Row;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * The input table every SQL function benchmark reads from.
 *
 * <p>One wide table covers all cases: the source passes row references, so unused columns cost
 * nothing per record, and a query reads only the columns it names. Columns are nullable, as in most
 * real tables, so the generated code keeps its null checks; only {@code s_n} contains nulls. Values
 * are generated from a fixed seed, so every run sees the same data.
 */
public final class BenchmarkTable {

    public static final String NAME = "t";

    /** Number of distinct rows the source cycles through. Must be a power of two. */
    public static final int POOL_SIZE = 4096;

    private static final long SEED = 42L;

    /** Column definitions, in order. Kept in sync with {@link #row(Random)}. */
    public static final String[][] COLUMNS = {
        {"i", "INT"},
        {"i2", "INT"},
        {"i3", "INT"},
        {"l", "BIGINT"},
        {"d", "DOUBLE"},
        {"price", "DECIMAL(10, 2)"},
        {"qty", "DECIMAL(19, 0)"},
        {"b", "BOOLEAN"},
        {"s", "STRING"},
        {"s2", "STRING"},
        {"s_long", "STRING"},
        {"s_utf8", "STRING"},
        {"s_n", "STRING"},
        {"s_int", "STRING"},
        {"s_dec", "STRING"},
        {"s_date", "STRING"},
        {"s_ts", "STRING"},
        {"s_json", "STRING"},
        {"s_url", "STRING"},
        {"s_csv", "STRING"},
        {"s_pat", "STRING"},
        {"s_b64", "STRING"},
        {"s_hex", "STRING"},
        {"s_ip", "STRING"},
        {"s_xml", "STRING"},
        {"dt", "DATE"},
        {"tm", "TIME(0)"},
        {"ts", "TIMESTAMP(3)"},
        {"ts2", "TIMESTAMP(3)"},
        {"ts_ltz", "TIMESTAMP_LTZ(3)"},
        {"arr", "ARRAY<INT>"},
        {"arr_s", "ARRAY<STRING>"},
        {"m", "MAP<STRING, INT>"},
        {"bin", "BYTES"}
    };

    private static final String ALNUM =
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    private static final String WORD_CHARS = ALNUM + "     ";
    private static final String NON_ASCII = "äöüßéèçñøåæœłžščřđ€中文字符日本語한국어Ωπλ";
    private static final DateTimeFormatter TS_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final LocalDateTime EPOCH_2020 = LocalDateTime.of(2020, 1, 1, 0, 0);

    private BenchmarkTable() {}

    /** DDL for the benchmark table backed by the given pool. */
    public static String ddl(String poolId, long numberOfRows) {
        StringBuilder sb = new StringBuilder("CREATE TABLE ").append(NAME).append(" (\n");
        for (int i = 0; i < COLUMNS.length; i++) {
            sb.append("  `").append(COLUMNS[i][0]).append("` ").append(COLUMNS[i][1]);
            sb.append(i < COLUMNS.length - 1 ? ",\n" : "\n");
        }
        return sb.append(") WITH (\n")
                .append("  'connector' = '")
                .append(PooledRowsTableFactory.IDENTIFIER)
                .append("',\n  'pool-id' = '")
                .append(poolId)
                .append("',\n  'number-of-rows' = '")
                .append(numberOfRows)
                .append("'\n)")
                .toString();
    }

    /** The generated pool of {@link #POOL_SIZE} rows. */
    public static List<Row> pool() {
        Random random = new Random(SEED);
        List<Row> rows = new ArrayList<>(POOL_SIZE);
        for (int i = 0; i < POOL_SIZE; i++) {
            Row row = row(random);
            if (row.getArity() != COLUMNS.length) {
                throw new IllegalStateException("Generated row does not match COLUMNS");
            }
            rows.add(row);
        }
        return rows;
    }

    /** A row with only the given columns set, the rest null. For correctness checks. */
    public static Row rowOf(Map<String, Object> values) {
        Row row = new Row(COLUMNS.length);
        for (Map.Entry<String, Object> e : values.entrySet()) {
            row.setField(indexOf(e.getKey()), e.getValue());
        }
        return row;
    }

    static int indexOf(String column) {
        for (int i = 0; i < COLUMNS.length; i++) {
            if (COLUMNS[i][0].equals(column)) {
                return i;
            }
        }
        throw new IllegalArgumentException("Unknown column " + column);
    }

    private static Row row(Random r) {
        LocalDateTime ts = EPOCH_2020.plusSeconds(r.nextInt(5 * 365 * 24 * 3600));
        LocalDateTime ts2 = ts.plusSeconds(r.nextInt(3 * 365 * 24 * 3600));
        int intValue = r.nextInt(2_000_000) - 1_000_000;
        String s = text(r, WORD_CHARS, 8, 24);
        byte[] bin = bytes(r, 16);
        return Row.of(
                intValue,
                r.nextInt(2_000_000) - 1_000_000,
                r.nextInt(2_000_000) - 1_000_000,
                ts.toEpochSecond(ZoneOffset.UTC),
                r.nextDouble() * 1000 + 0.001,
                BigDecimal.valueOf(r.nextInt(100_000_000) - 50_000_000, 2),
                BigDecimal.valueOf(r.nextInt(1_000_000)),
                r.nextBoolean(),
                s,
                // Shares a prefix with s half of the time, so comparisons look past the first byte.
                r.nextBoolean()
                        ? s.substring(0, s.length() / 2) + text(r, ALNUM, 4, 12)
                        : text(r, WORD_CHARS, 8, 24),
                text(r, WORD_CHARS, 200, 300),
                mixedText(r, 8, 24),
                r.nextInt(5) == 0 ? null : text(r, WORD_CHARS, 8, 24),
                Integer.toString(intValue),
                BigDecimal.valueOf(r.nextInt(100_000_000) - 50_000_000, 2).toPlainString(),
                ts.toLocalDate().toString(),
                ts.format(TS_FORMAT),
                json(r),
                url(r),
                csv(r),
                "%" + text(r, "abcdefghijklmnopqrstuvwxyz", 1, 2) + "%",
                Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)),
                hex(bin),
                r.nextInt(224) + "." + r.nextInt(256) + "." + r.nextInt(256) + "." + r.nextInt(256),
                xml(r),
                ts.toLocalDate(),
                LocalTime.ofSecondOfDay(r.nextInt(24 * 3600)),
                ts.plusNanos(r.nextInt(1000) * 1_000_000L),
                ts2.plusNanos(r.nextInt(1000) * 1_000_000L),
                ts.plusNanos(r.nextInt(1000) * 1_000_000L).toInstant(ZoneOffset.UTC),
                intArray(r, 8),
                stringArray(r, 8),
                stringIntMap(r, 8),
                bin);
    }

    private static String text(Random r, String alphabet, int minLen, int maxLen) {
        int len = minLen + r.nextInt(maxLen - minLen + 1);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            sb.append(alphabet.charAt(r.nextInt(alphabet.length())));
        }
        return sb.toString();
    }

    /** About a third of the characters outside ASCII, the rest ASCII letters and digits. */
    private static String mixedText(Random r, int minLen, int maxLen) {
        int len = minLen + r.nextInt(maxLen - minLen + 1);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            String alphabet = r.nextInt(3) == 0 ? NON_ASCII : ALNUM;
            sb.append(alphabet.charAt(r.nextInt(alphabet.length())));
        }
        return sb.toString();
    }

    private static String json(Random r) {
        return "{\"id\":"
                + r.nextInt(1_000_000)
                + ",\"name\":\""
                + text(r, ALNUM, 6, 12)
                + "\",\"active\":"
                + r.nextBoolean()
                + ",\"score\":"
                + (r.nextInt(10_000) / 100.0)
                + ",\"tags\":[\""
                + text(r, ALNUM, 3, 6)
                + "\",\""
                + text(r, ALNUM, 3, 6)
                + "\"],\"address\":{\"city\":\""
                + text(r, ALNUM, 5, 10)
                + "\",\"zip\":\""
                + (10000 + r.nextInt(90000))
                + "\"}}";
    }

    private static String url(Random r) {
        return "https://"
                + text(r, "abcdefghijklmnopqrstuvwxyz", 4, 10)
                + ".example.com:8080/"
                + text(r, ALNUM, 3, 8)
                + "/"
                + text(r, ALNUM, 3, 8)
                + "?id="
                + r.nextInt(100_000)
                + "&q="
                + text(r, ALNUM, 3, 8)
                + "#"
                + text(r, ALNUM, 2, 6);
    }

    /** Six {@code word-number} tokens separated by commas, e.g. {@code abc-12,de-3456,...}. */
    private static String csv(Random r) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 6; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(text(r, "abcdefghijklmnopqrstuvwxyz", 2, 6))
                    .append('-')
                    .append(r.nextInt(10_000));
        }
        return sb.toString();
    }

    private static String xml(Random r) {
        return "<order id=\""
                + r.nextInt(100_000)
                + "\"><customer>"
                + text(r, ALNUM, 4, 10)
                + "</customer><total>"
                + (r.nextInt(100_000) / 100.0)
                + "</total></order>";
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private static String[] stringArray(Random r, int size) {
        String[] values = new String[size];
        for (int i = 0; i < size; i++) {
            values[i] = text(r, ALNUM, 3, 8);
        }
        return values;
    }

    private static Integer[] intArray(Random r, int size) {
        Integer[] values = new Integer[size];
        for (int i = 0; i < size; i++) {
            values[i] = r.nextInt(1000);
        }
        return values;
    }

    private static Map<String, Integer> stringIntMap(Random r, int size) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            map.put("k" + i, r.nextInt(1000));
        }
        return map;
    }

    private static byte[] bytes(Random r, int size) {
        byte[] bytes = new byte[size];
        r.nextBytes(bytes);
        return bytes;
    }
}
