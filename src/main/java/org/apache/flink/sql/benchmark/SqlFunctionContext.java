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
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TablePipeline;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.util.UUID;

/**
 * Runs {@code SELECT <expression> FROM t} into a blackhole sink, as one bounded job per JMH
 * invocation, using the public Table API only.
 *
 * <p>The source, the projection and the sink are chained into a single task, so the per-record cost
 * is the pool lookup, the generated projection that evaluates the expression, and the sink call.
 * The {@code baseline} case selects a column unchanged and measures everything but the function.
 */
public class SqlFunctionContext extends FlinkEnvironmentContext {

    private StreamTableEnvironment tEnv;
    private String poolId;
    private TablePipeline pipeline;

    /** Prepares the table environment and the query; call from the subclass's setup. */
    protected void setUpQuery(String expression, long numberOfRows) {
        tEnv = StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode());
        poolId = UUID.randomUUID().toString();
        RowPools.register(poolId, BenchmarkTable.pool());
        tEnv.executeSql(BenchmarkTable.ddl(poolId, numberOfRows));
        pipeline =
                tEnv.sqlQuery("SELECT " + expression + " AS r FROM " + BenchmarkTable.NAME)
                        .insertInto(TableDescriptor.forConnector("blackhole").build());
    }

    public void execute() throws Exception {
        pipeline.execute().await();
    }

    @Override
    public void tearDown() throws Exception {
        if (poolId != null) {
            RowPools.remove(poolId);
        }
        super.tearDown();
    }
}
