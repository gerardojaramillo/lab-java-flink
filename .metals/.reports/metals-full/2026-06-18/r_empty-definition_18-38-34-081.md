error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkBatchTable.java:_empty_/usingOfFlinkStreamTable#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkBatchTable.java
empty definition using pc, found symbol in pc: _empty_/usingOfFlinkStreamTable#
found definition using semanticdb; symbol local9
empty definition using fallback
non-local guesses:

offset: 2044
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkBatchTable.java
text:
```scala
package org.example;

import java.io.File;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import org.apache.flink.types.Row;
import org.apache.flink.api.common.typeinfo.Types;

class UsingOfFlinkBatchTable {

    public void processPeople() throws Exception {
        var filename = "<HOME>/Files/people.csv";
        var fileSource = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                Path.fromLocalFile(new File(filename)))
                .build();
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        var tableEnv = StreamTableEnvironment.create(env);
        var dataStream = env.fromSource(fileSource,
                WatermarkStrategy.noWatermarks(),
                "UsingOfFlinkStreamTable:${processPeople}")
                .map(line -> {
                    var split = line.split(",");
                    return Row.of(split[0], split[1], Integer.parseInt(split[2]), split[3]);
                }).returns(Types.ROW_NAMED(new String[] { "name", "country", "age", "gender" }, Types.STRING,
                        Types.STRING, Types.INT, Types.STRING));

        tableEnv.createTemporaryView("dataStream", dataStream);
        var table = tableEnv.sqlQuery("""
                    select gender, count(gender) cases
                      from dataStream
                  group by gender
                """);
        table.execute().print();
        env.execute();
    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkBatchTable = new UsingOfFlinkBatchTable();
        usingOfFlinkStrea@@mTable.processPeople();
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/usingOfFlinkStreamTable#