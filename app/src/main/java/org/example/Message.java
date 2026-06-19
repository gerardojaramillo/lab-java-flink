package org.example;

public class Message {

    String key;

    String value;

    long timestamp;

    int partition;

    long offset;

    String topic;

    public Message() {
        super();
    }

    public Message(String key, String value, long timestamp, int partition, long offset,
            String topic) {
        this.key = key;
        this.value = value;
        this.timestamp = timestamp;
        this.partition = partition;
        this.offset = offset;
        this.topic = topic;
    }

    @Override
    public String toString() {
        StringBuilder b = new StringBuilder();
        b.append(key);
        b.append(',').append(value);
        b.append(',').append(timestamp);
        b.append(',').append(partition);
        b.append(',').append(offset);
        b.append(',').append(topic);
        return b.toString();
    }

}