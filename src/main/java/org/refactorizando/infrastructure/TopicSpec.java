package org.refactorizando.infrastructure;

import java.util.LinkedHashMap;
import java.util.Map;

public final  class TopicSpec {
    private final String topicName;

    private final int partition;

    private short replicationFactor;

    Map<String,String> configurations = new LinkedHashMap<>();

    private TopicSpec(String topicName, int partition, short replicationFactor) {
        this.replicationFactor = replicationFactor;
        this.partition = partition;
        this.topicName = topicName;
    }

    public static TopicSpec of (String topicName, int partition, short replicationFactor){
        return new TopicSpec(topicName, partition, replicationFactor);
    }

    public  TopicSpec configure(String key,String value){
        configurations.put(key, value);
        return this;
    }

    public String getTopicName() {
        return topicName;
    }

    public int getPartition() {
        return partition;
    }

    public short getReplicationFactor() {
        return replicationFactor;
    }

    public Map<String,String> getConfigurations() {
        return configurations;
    }
}

