error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java:_empty_/StreamExecutionEnvironment#getExecutionEnvironment#execute#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#getExecutionEnvironment#execute#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 785
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
text:
```scala
package org.example;

import java.io.File;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class UsingOfFlinkSource {

    public void loadData(String filename) {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var fileSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), Path.fromLocalFile(new File(""))).build();
        var dataStream = env.fromSource(fileSource, WatermarkStrategy.noWatermarks(), "");
        dataStream.print();
        env.execute@@();
    }

    public static void main(String[] args) throws Exception {

    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#getExecutionEnvironment#execute#