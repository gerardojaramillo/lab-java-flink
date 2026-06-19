/**
 * UsingOfFlinkKafkaSource.java
 */

package org.example;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

class UsingOfFlinkKafkaSource {

    void streamingStart() throws Exception {
        var kafkaSource = KafkaSource.<Message>builder()
                .setBootstrapServers("localhost:9094,localhost:9095,localhost:9096")
                .setGroupId("dummy-group")
                .setTopics("dummy")
                .setDeserializer(new KafkaMessageDeserialization())
                // .setValueOnlyDeserializer(new SimpleStringSchema())
                .setStartingOffsets(OffsetsInitializer.latest())
                .build();
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);
        var dataStream = env.fromSource(kafkaSource,
                WatermarkStrategy.noWatermarks(), "UsingOfFlinkKafkaSource");

        dataStream.print();
        env.execute();
    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkKafkaSource = new UsingOfFlinkKafkaSource();
        usingOfFlinkKafkaSource.streamingStart();
    }

    static class KafkaMessageDeserialization implements KafkaRecordDeserializationSchema<Message> {

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Message> out)
                throws IOException {
            String key = record.key() != null ? new String(record.key(), StandardCharsets.UTF_8)
                    : null;
            String value = new String(record.value(), StandardCharsets.UTF_8);
            out.collect(new Message(
                    key, value,
                    record.timestamp(),
                    record.partition(), record.offset(), record.topic()));
        }

        @Override
        public TypeInformation<Message> getProducedType() {
            return TypeInformation.of(Message.class);
        }

    }

}
