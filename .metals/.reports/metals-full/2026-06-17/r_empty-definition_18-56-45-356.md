error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java:_empty_/File#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
empty definition using pc, found symbol in pc: _empty_/File#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 552
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
text:
```scala
package org.example;

import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class UsingOfFlinkSource {

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var fileSource = FileSource<String>.forRecordStreamFormat(new TextLineInputFormat(), Path.fromLocalFile(new Fi@@le("")));
        env.execute();
        System.out.println("Nice...");
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/File#