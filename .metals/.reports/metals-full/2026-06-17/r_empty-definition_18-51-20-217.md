error id: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java:_empty_/StreamExecutionEnvironment#getExecutionEnvironment#
file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#getExecutionEnvironment#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 234
uri: file://<WORKSPACE>/app/src/main/java/org/example/UsingOfFlinkSource.java
text:
```scala
package org.example;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class UsingOfFlinkSource {

    public static void main(String[] args) {
        var env = StreamExecutionEnvironment.getExecu@@tionEnvironment();
        
        System.out.println("Nice...");
    }

}

```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/StreamExecutionEnvironment#getExecutionEnvironment#