/**
 * UsingOfFlinkSource.java
 * 
 */

package org.example;

import java.io.File;
import java.util.Objects;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class UsingOfFlinkSource {

    public void loadData(String filename) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        var fileSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(),
                        Path.fromLocalFile(new File(filename)))
                .build();
        var dataStream = env.fromSource(fileSource,
                WatermarkStrategy.noWatermarks(), "UsingOfFlinkSource");
        var persons = dataStream
                .filter(new FilterFunction<String>() {
                    @Override
                    public boolean filter(String value) throws Exception {
                        return !Objects.isNull(value);
                    }
                })
                .map(new MapFunction<String, String>() {
                    @Override
                    public String map(String value) throws Exception {
                        return value.toUpperCase();
                    }
                });
        persons.print();

        env.execute();
    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkSource = new UsingOfFlinkSource();
        usingOfFlinkSource.loadData("/Users/millodev/Files/people.csv");
    }

    static class Splitter implements FlatMapFunction<String, Tuple2<String, String>> {
        @Override
        public void flatMap(String value, Collector<Tuple2<String, String>> out) throws Exception {
            for (String split : value.split(",")) {
                out.collect(new Tuple2<String, String>(split, ""));
            }
        }
    }

}
