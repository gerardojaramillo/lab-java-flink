error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java:_empty_/dataStreamResult#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
empty definition using pc, found symbol in pc: _empty_/dataStreamResult#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 1966
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkStreamTable.java
text:
```scala
/**
 * UsingOfFlinkStreamTable.java
 * 
 */

package org.example;

import java.io.File;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.api.common.typeinfo.Types;

class UsingOfFlinkStreamTable {

    void continuousReading() throws Exception {
        var filename = "<HOME>/Files/people.csv";
        var fileSource = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                Path.fromLocalFile(new File(filename))).build();
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var tableEnv = StreamTableEnvironment.create(env);
        env.setParallelism(4);
        var dataStream = env.fromSource(fileSource, WatermarkStrategy.noWatermarks(),
                "UsingOfFlinkStreamTable")
                .map(line -> {
                    var splitLine = line.split(",");
                    return Row.of(splitLine[0], splitLine[1], splitLine[2], splitLine[3]);
                })
                .returns(Types.ROW_NAMED(new String[] { "name", "country", "age", "gender" }, Types.STRING,
                        Types.STRING, Types.STRING,
                        Types.STRING));

        tableEnv.createTemporaryView("dataStream", dataStream);
        var aggrTable = tableEnv.sqlQuery(
                """
                          select gender, COUNT(gender) AS COUNTER
                            from dataStream
                        group by gender
                                      """);

        var result = tableEnv.toChangelogStream(aggrTable);
        dataStre@@amResult.filter(row -> {
            var kind = row.getKind();
            return kind == RowKind.INSERT || kind == RowKind.UPDATE_AFTER;
        });

        DATA
    }

    public static void main(String[] args) throws Exception {
        var usingOfFlinkStreamTable = new UsingOfFlinkStreamTable();
        usingOfFlinkStreamTable.continuousReading();
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/dataStreamResult#