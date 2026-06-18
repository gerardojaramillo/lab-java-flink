error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java:_empty_/Path#fromLocalFile#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
empty definition using pc, found symbol in pc: _empty_/Path#fromLocalFile#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 639
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
text:
```scala
package org.example;

import java.io.File;

import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.codehaus.commons.compiler.util.resource.FileResource;

public class UsingOfFlinkSource {

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        FileResource fileSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), Path.fr@@omLocalFile(new File(""))).build();
        env.execute();
        System.out.println("Nice...");
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/Path#fromLocalFile#