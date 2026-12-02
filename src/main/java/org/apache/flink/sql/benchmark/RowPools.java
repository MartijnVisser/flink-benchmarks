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

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Rows for the {@code pooled-rows} connector, keyed by pool id.
 *
 * <p>Benchmarks run on an in-process MiniCluster, so the client registers a pool here and the
 * source task reads it from the same JVM. This keeps the rows out of the job graph.
 */
public final class RowPools {

    private static final Map<String, List<Row>> POOLS = new ConcurrentHashMap<>();

    private RowPools() {}

    public static void register(String poolId, List<Row> rows) {
        POOLS.put(poolId, rows);
    }

    public static void remove(String poolId) {
        POOLS.remove(poolId);
    }

    static List<Row> get(String poolId) {
        List<Row> rows = POOLS.get(poolId);
        if (rows == null) {
            throw new IllegalStateException("No row pool registered under id " + poolId);
        }
        return rows;
    }
}
