package org.refactorizando.infrastructure;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.refactorizando.configuration.KafkaPOCProperties;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class MyKafkaBoostrap {

    public static void boostrap() throws Exception {
        var bootstrap = KafkaPOCProperties.getProperties().getProperty("kafka.url");
        List<TopicSpec> topics = List.of(
                TopicSpec.of(KafkaPOCProperties.getProperties().getProperty("kafka.topic-name"),2,(short) 1)
                        .configure(TopicConfig.RETENTION_MS_CONFIG,String.valueOf(Duration.ofDays(3).toMillis()))
                        .configure(TopicConfig.CLEANUP_POLICY_CONFIG,TopicConfig.CLEANUP_POLICY_DELETE)
        );
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "8000");

        log("Kafka bootstrap starting (bootstrap=%s)", bootstrap);

        try (AdminClient admin = AdminClient.create(props)) {
            describeCluster(admin);

            for (TopicSpec t : topics) {
                ensureTopic(admin, t);
            }

            log("Kafka bootstrap OK");
        }
    }

    private static void describeCluster(AdminClient admin) throws Exception {
        DescribeClusterResult r = admin.describeCluster();
        String clusterId = r.clusterId().get();
        int nodes = r.nodes().get().size();
        log("Cluster: id=%s nodes=%d", clusterId, nodes);
    }

    private static void ensureTopic(AdminClient admin, TopicSpec spec) throws Exception {
        NewTopic topic = new NewTopic(spec.getTopicName(), spec.getPartition(), spec.getReplicationFactor())
                .configs(spec.getConfigurations());

        try {
            admin.createTopics(List.of(topic)).all().get();
            log("CREATED  topic=%s partitions=%d rf=%d", spec.getTopicName(), spec.getPartition(), spec.getReplicationFactor());
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof TopicExistsException) {
                int actualPartitions = admin.describeTopics(List.of(spec.getTopicName()))
                        .allTopicNames().get()
                        .get(spec.getTopicName())
                        .partitions().size();

                log("EXISTS   topic=%s partitions=%d", spec.getTopicName(), actualPartitions);
            } else {
                throw new RuntimeException("Failed to create topic '" + spec.getTopicName() + "': " + cause, cause);
            }
        }
    }



    private static void log(String fmt, Object... args) {
        System.out.println("[bootstrap] " + String.format(fmt, args));
    }
}
