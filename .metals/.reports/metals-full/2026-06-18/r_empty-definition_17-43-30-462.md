error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java:_empty_/StreamExecutionEnvironment#getExecutionEnvironment#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#getExecutionEnvironment#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 722
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
text:
```scala
package org.example;

import java.io.File;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

class UsingOfFlinkStreamTable {

    public void processPeople() throws Exception {
        var fileSource = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                Path.fromLocalFile(new File("")))
                .build();

        var env = StreamExecutionEnvironment.getExecuti@@onEnvironment();
        var tableEnv = StreamTableEnvironment.create(env);
        var dataStream = env.fromSource(fileSource,
                WatermarkStrategy.noWatermarks(), "UsingOfFlinkStreamTable:${}");
        tableEnv.createTemporaryView("dataStream", dataStream);
        var table = tableEnv.sqlQuery("select * from dataStream");

        table.execute().print();

        env.execute();
    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkStreamTable = new UsingOfFlinkStreamTable();
        usingOfFlinkStreamTable.processPeople();
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#getExecutionEnvironment#