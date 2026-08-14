package com.analytics.producer;

import com.analytics.common.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end check that the producer publishes events a consumer can read back and parse.
 *
 * <p>Runs against a real Kafka broker in KRaft mode via Testcontainers. Named {@code *IT} so it is
 * driven by failsafe rather than surefire, and skipped unless {@code -DskipITs=false} is passed.
 * That separation is what makes a Docker/Testcontainers failure in CI distinguishable from a
 * compilation or unit test failure.
 */
@Testcontainers
class EventProducerIT {

    /**
     * The official Apache Kafka image in KRaft mode. No Zookeeper anywhere in this project.
     * Pinned to the same 4.1.x line as the kafka-clients dependency.
     */
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.2");

    @Test
    @DisplayName("published events are readable and parse back into equal OrderEvents")
    void publishesParseableEvents() throws Exception {
        String topic = "it-events-" + UUID.randomUUID();
        int expected = 100;

        ProducerOptions options = ProducerOptions.parse(new String[]{
                "--bootstrap-servers", KAFKA.getBootstrapServers(),
                "--topic", topic,
                "--rate", "200",
                "--duration", "2",
                "--seed", "4242"
        }, Map.of());

        try (Producer<String, String> producer =
                     new KafkaProducer<>(EventProducerApp.producerProperties(options))) {
            EventProducerApp.run(producer, options);
        }

        List<ConsumerRecord<String, String>> records = drain(topic, expected, Duration.ofSeconds(30));

        assertFalse(records.isEmpty(), "producer should have published something");
        assertTrue(records.size() >= expected,
                "expected at least " + expected + " records, got " + records.size());

        OrderEventJson json = new OrderEventJson();
        for (ConsumerRecord<String, String> record : records) {
            OrderEvent event = json.fromJson(record.value());
            // The key must be the order id, so per-order events stay in partition order.
            assertEquals(event.orderId(), record.key());
            assertTrue(event.quantity() > 0);
            assertEquals(2, event.amount().scale());
        }
    }

    @Test
    @DisplayName("the idempotent producer config is accepted by a real broker")
    void idempotentConfigIsValid() throws Exception {
        String topic = "it-idempotence-" + UUID.randomUUID();

        ProducerOptions options = ProducerOptions.parse(new String[]{
                "--bootstrap-servers", KAFKA.getBootstrapServers(),
                "--topic", topic,
                "--rate", "50",
                "--duration", "1"
        }, Map.of());

        Properties props = EventProducerApp.producerProperties(options);
        assertEquals(true, props.get("enable.idempotence"));
        assertEquals("all", props.get("acks"));

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            EventProducerApp.run(producer, options);
        }

        assertFalse(drain(topic, 1, Duration.ofSeconds(30)).isEmpty());
    }

    @Test
    @DisplayName("burst mode raises the target category's share of published events")
    void burstIsVisibleOnTheTopic() throws Exception {
        String topic = "it-burst-" + UUID.randomUUID();
        String target = "ELECTRONICS";

        ProducerOptions options = ProducerOptions.parse(new String[]{
                "--bootstrap-servers", KAFKA.getBootstrapServers(),
                "--topic", topic,
                "--rate", "300",
                "--duration", "3",
                "--burst",
                "--burst-category", target,
                "--burst-multiplier", "15",
                "--burst-start", "0",
                "--burst-seconds", "3"
        }, Map.of());

        try (Producer<String, String> producer =
                     new KafkaProducer<>(EventProducerApp.producerProperties(options))) {
            EventProducerApp.run(producer, options);
        }

        List<ConsumerRecord<String, String>> records = drain(topic, 200, Duration.ofSeconds(30));
        assertFalse(records.isEmpty());

        OrderEventJson json = new OrderEventJson();
        long targetCount = records.stream()
                .map(r -> json.fromJson(r.value()))
                .filter(e -> e.category().equals(target))
                .count();

        // With six categories and a 15x multiplier the target should be the clear majority;
        // without a burst it would sit near one sixth.
        double share = (double) targetCount / records.size();
        assertTrue(share > 0.5,
                "burst category should dominate during the burst, got share " + share);
    }

    /**
     * Reads from the beginning of a topic until {@code minRecords} are seen or the timeout expires.
     */
    private static List<ConsumerRecord<String, String>> drain(
            String topic, int minRecords, Duration timeout) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.nanoTime() < deadline && collected.size() < minRecords) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                batch.forEach(collected::add);
            }
        }
        return collected;
    }
}
