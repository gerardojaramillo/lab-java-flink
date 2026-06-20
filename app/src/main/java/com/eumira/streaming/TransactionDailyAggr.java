/**
 * TransactionDailyAggr.java
 * @author Gerardo Jaramillo
 */

package com.eumira.streaming;

import java.time.ZoneId;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

public class TransactionDailyAggr {

    public void initAggr() throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var tableEnv = StreamTableEnvironment.create(env);
        tableEnv.getConfig().setLocalTimeZone(ZoneId.of("America/Mexico_City"));

        tableEnv.executeSql(
                """
                        CREATE TABLE transaction (
                            transaction_id          BIGINT,
                            atm_id                  BIGINT,
                            card_type               STRING,
                            operation_type          STRING,
                            amount                  DECIMAL(18,2),
                            card_number             STRING,
                            uuid                    STRING,
                            transaction_timestamp   TIMESTAMP_LTZ(3),

                            -- Metadata de Kafka, extraída automáticamente por el conector,
                            -- sin parseo manual ni deserializador custom

                            kafka_partition         BIGINT            METADATA FROM 'partition'    VIRTUAL,
                            kafka_offset            BIGINT            METADATA FROM 'offset'       VIRTUAL,
                            kafka_timestamp         TIMESTAMP_LTZ(3)  METADATA FROM 'timestamp'    VIRTUAL,

                            -- El key de Kafka NO es metadata: es una columna física normal
                            -- mapeada vía key.format/key.fields en el WITH de abajo
                            kafka_key               STRING,

                            -- Watermark sobre el event-time DEL NEGOCIO (created_at),
                            -- no sobre kafka_timestamp (que es cuándo el broker lo recibió)

                            WATERMARK FOR transaction_timestamp AS transaction_timestamp - INTERVAL '5' SECOND
                            ) WITH (
                                'connector' = 'kafka',
                                'topic' = 'atm-transaction-store',
                                'properties.bootstrap.servers' = 'localhost:9093,localhost:9094,localhost:9095',
                                'properties.group.id' = 'atm-transaction-store-group',
                                'key.format' = 'raw',
                                'key.fields' = 'kafka_key',
                                'value.format' = 'json',
                                'value.fields-include' = 'EXCEPT_KEY',
                                'value.json.fail-on-missing-field' = 'false',
                                'value.json.ignore-parse-errors' = 'true',
                                'value.json.timestamp-format.standard' = 'ISO-8601',
                                -- 'scan.startup.mode' = 'latest-offset'
                                'scan.startup.mode' = 'earliest-offset'
                            )
                            """);

        var table = tableEnv.sqlQuery("""
                    SELECT COUNT(*) AS COUNTER FROM transaction
                """);

        DataStream<Row> resultStream = tableEnv.toChangelogStream(table);

        resultStream.filter(row -> {
            RowKind kind = row.getKind();
            return kind == RowKind.INSERT || kind == RowKind.UPDATE_AFTER;
        }).map(row -> row.getField("COUNTER"))
                .print();
        env.execute();
    }

    public static void main(String[] args) throws Exception {
        var dailyAggr = new TransactionDailyAggr();
        dailyAggr.initAggr();
    }

}
