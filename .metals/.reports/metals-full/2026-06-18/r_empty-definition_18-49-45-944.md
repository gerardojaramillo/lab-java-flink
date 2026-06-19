error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java:_empty_/WatermarkStrategy#noWatermarks#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
empty definition using pc, found symbol in pc: _empty_/WatermarkStrategy#noWatermarks#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 867
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
text:
```scala
/**
 * UsingOfFlinkStreamTable.java
 * 
 */

package org.example;

import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.File;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;

class UsingOfFlinkStreamTable {

    void continuousReading() throws Exception {
        var filename = "<HOME>/Files/people.csv";
        var fileSource = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                Path.fromLocalFile(new File(filename))).build();

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        var dataStream = env.fromSource(fileSource, WatermarkStrategy.noWat@@ermarks(), "");

    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkStreamTable = new UsingOfFlinkStreamTable();
        usingOfFlinkStreamTable.continuousReading();
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/WatermarkStrategy#noWatermarks#