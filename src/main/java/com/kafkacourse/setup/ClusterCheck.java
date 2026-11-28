package com.kafkacourse.setup;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.Node;

import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Setup check: can our Java program, running on our own machine,
 * reach the Kafka cluster running in Docker?
 */
public class ClusterCheck {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9095";

    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

        try (Admin admin = Admin.create(config)) {
            DescribeClusterResult cluster = admin.describeCluster();
            try {
                System.out.println("Cluster id: " + cluster.clusterId().get(15, TimeUnit.SECONDS));
                for (Node broker : cluster.nodes().get(15, TimeUnit.SECONDS)) {
                    System.out.printf("Broker %d is at %s:%d%n", broker.id(), broker.host(), broker.port());
                }
            } catch (TimeoutException e) {
                System.out.println("No answer from the cluster within 15 seconds.");
                System.out.println("Is Docker running? Try: docker compose start");
            }
        }
    }
}