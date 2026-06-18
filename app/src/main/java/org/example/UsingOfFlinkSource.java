/**
 * UsingOfFlinkSource.java
 * 
 */

package org.example;

import java.io.File;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class UsingOfFlinkSource {

    public void loadData(String filename) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var fileSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), Path.fromLocalFile(new File(filename))).build();
        var dataStream = env.fromSource(fileSource, WatermarkStrategy.noWatermarks(), "UsingOfFlinkSource");
        dataStream
                .map(line -> line.trim()).print();
        env.execute();
    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkSource = new UsingOfFlinkSource();
        usingOfFlinkSource.loadData("/Users/m4station/Files/albums.csv");
    }

}
