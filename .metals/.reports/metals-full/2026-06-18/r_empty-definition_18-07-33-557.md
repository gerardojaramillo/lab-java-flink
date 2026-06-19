error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java:_empty_/StreamExecutionEnvironment#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 847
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

import org.apache.flink.types.Row;
import org.apache.flink.api.common.typeinfo.Types;

class UsingOfFlinkStreamTable {

    public void processPeople() throws Exception {
        var filename = "<HOME>/Files/people.csv";
        var fileSource = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                Path.fromLocalFile(new File(filename)))
                .build();
        var env = StreamExecu@@tionEnvironment.getExecutionEnvironment();
        var tableEnv = StreamTableEnvironment.create(env);
        var dataStream<Row>= env.fromSource(fileSource,
                WatermarkStrategy.noWatermarks(),
                "UsingOfFlinkStreamTable:${processPeople}")
                .map(line -> {
                    var split = line.split(",");
                    return Row.of(split[0]);
                });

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

empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#