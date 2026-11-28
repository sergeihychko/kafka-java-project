package com.kafkacourse.ch04;

import com.kafkacourse.common.ClickEvent;
import com.kafkacourse.common.JsonSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.Random;

public class ClickstreamProducer {

    // Connect ot the cluster
    private static final String BOOTSTRAP_SERVERS = "localhost:9092, localhost:9094, localhost:9095";
    private static final String TOPIC = "clickstream-EVENTS";

    private static final List<String> EVENT_TYPES = List.of("page_views", "search", "add_to_cart", "purchase_completed");
    private static final List<String> USER_IDS = List.of("user_501", "user_502", "user_503", "user_504", "user_505", "user_506", "user_507");
    private static final Random RANDOM = new Random();

    public static void main(String[] args) {
        // Step 1.
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "event-tracking-service-demo");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class.getName());

        // Step 2. Create the producer (try-with-resources closes it for us at the end)
        try(KafkaProducer<String, ClickEvent> producer = new KafkaProducer<>(config)) {

            for (int i = 0; i < 20; i++) {
                // 3. Define the message - a key and a value
                String userId = USER_IDS.get(RANDOM.nextInt(USER_IDS.size()));
                ClickEvent event = makeClickEvent(userId);
                ProducerRecord<String, ClickEvent> record = new ProducerRecord<>(TOPIC, userId, event);

                // 4 + 5. send the message, and say what to do when the answer comes
                producer.send(record, (metadata, exception) -> deliveryReport(userId, metadata, exception));
                System.out.println("Queued " + userId + " : " + event);
            }

            //Step 6: Make sure nothing is left behind
            System.out.println("Flushing after all messages sent...");
            producer.flush();
        }
    }

    private static ClickEvent makeClickEvent(String userId) {
        String eventType = EVENT_TYPES.get(RANDOM.nextInt(EVENT_TYPES.size()));
        return new ClickEvent(userId, eventType, System.currentTimeMillis() / 1000.0);
    }

    private static void deliveryReport(String userId, RecordMetadata metadata, Exception exception) {
        if (exception != null){
            System.out.println("Delivery failed for key=" + userId + " : " + exception);
        }else {
            System.out.printf("Delivery to %s [partition %d] offset %d key=%s (thread: %s)%n",
                    metadata.topic(), metadata.partition(), metadata.offset(), userId, Thread.currentThread().getName());
        }
    }

}