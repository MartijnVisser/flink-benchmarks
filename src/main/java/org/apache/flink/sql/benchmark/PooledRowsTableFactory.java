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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.RuntimeConverter;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A bounded scan source that emits {@code number-of-rows} rows by cycling through a pool of
 * pre-built rows registered in {@link RowPools}.
 *
 * <p>The pool is converted to internal rows and round-tripped through the table's own serializer
 * once, when the task opens, so the operators downstream see binary rows as they would after a
 * network shuffle. Emitting a row is an array lookup, which keeps the source's per-record cost low
 * and constant. Uses only public connector API.
 */
public class PooledRowsTableFactory implements DynamicTableSourceFactory {

    public static final String IDENTIFIER = "pooled-rows";

    public static final ConfigOption<String> POOL_ID =
            ConfigOptions.key("pool-id").stringType().noDefaultValue();

    public static final ConfigOption<Long> NUMBER_OF_ROWS =
            ConfigOptions.key("number-of-rows").longType().noDefaultValue();

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(POOL_ID);
        options.add(NUMBER_OF_ROWS);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Collections.emptySet();
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();
        DataType rowType = context.getCatalogTable().getResolvedSchema().toPhysicalRowDataType();
        return new PooledRowsSource(
                helper.getOptions().get(POOL_ID), helper.getOptions().get(NUMBER_OF_ROWS), rowType);
    }

    private static final class PooledRowsSource implements ScanTableSource {

        private final String poolId;
        private final long numberOfRows;
        private final DataType rowType;

        private PooledRowsSource(String poolId, long numberOfRows, DataType rowType) {
            this.poolId = poolId;
            this.numberOfRows = numberOfRows;
            this.rowType = rowType;
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return ChangelogMode.insertOnly();
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
            final TypeInformation<RowData> typeInfo = context.createTypeInformation(rowType);
            final DataStructureConverter converter = context.createDataStructureConverter(rowType);
            return new DataStreamScanProvider() {
                @Override
                public DataStream<RowData> produceDataStream(
                        ProviderContext providerContext, StreamExecutionEnvironment env) {
                    return env.fromSource(
                                    new NumberSequenceSource(0, numberOfRows - 1),
                                    WatermarkStrategy.noWatermarks(),
                                    "pooled-rows-sequence")
                            .setParallelism(1)
                            .map(new PoolLookup(poolId, converter, typeInfo))
                            .returns(typeInfo)
                            .setParallelism(1)
                            .name("pooled-rows");
                }

                @Override
                public boolean isBounded() {
                    return true;
                }
            };
        }

        @Override
        public DynamicTableSource copy() {
            return new PooledRowsSource(poolId, numberOfRows, rowType);
        }

        @Override
        public String asSummaryString() {
            return IDENTIFIER;
        }
    }

    /** Maps a sequence number to a row of the pool. */
    private static final class PoolLookup extends RichMapFunction<Long, RowData> {

        private static final long serialVersionUID = 1L;

        private final String poolId;
        private final DynamicTableSource.DataStructureConverter converter;
        private final TypeInformation<RowData> typeInfo;

        private transient RowData[] pool;
        private transient int mask;

        private PoolLookup(
                String poolId,
                DynamicTableSource.DataStructureConverter converter,
                TypeInformation<RowData> typeInfo) {
            this.poolId = poolId;
            this.converter = converter;
            this.typeInfo = typeInfo;
        }

        @Override
        public void open(OpenContext openContext) throws Exception {
            converter.open(
                    RuntimeConverter.Context.create(getRuntimeContext().getUserCodeClassLoader()));
            TypeSerializer<RowData> serializer = getRuntimeContext().createSerializer(typeInfo);
            List<Row> rows = RowPools.get(poolId);
            int size = Integer.highestOneBit(rows.size());
            if (size != rows.size()) {
                throw new IllegalArgumentException(
                        "Pool size must be a power of two, was " + rows.size());
            }
            pool = new RowData[size];
            DataOutputSerializer out = new DataOutputSerializer(256);
            for (int i = 0; i < size; i++) {
                out.clear();
                serializer.serialize((RowData) converter.toInternal(rows.get(i)), out);
                pool[i] = serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
            }
            mask = size - 1;
        }

        @Override
        public RowData map(Long value) {
            return pool[(int) (value & mask)];
        }
    }
}
