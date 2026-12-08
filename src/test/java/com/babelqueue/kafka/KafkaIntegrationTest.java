package com.babelqueue.kafka;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import com.babelqueue.Redrive;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Live-broker integration tests for the Kafka transport (§6) — opt-in.
 *
 * <p>Skipped in the normal suite. Enable with {@code BQ_INTEGRATION=1} and (optionally) point at a broker with
 * {@code BQ_KAFKA_BROKERS} (default {@code localhost:9092}). The CI {@code integration} job runs an
 * {@code apache/kafka} KRaft service container. Every test uses unique topic names, so the broker can be reused. The record-key tests (§6.5) read every hop back
 * from the broker.
 */
@EnabledIfEnvironmentVariable(named = "BQ_INTEGRATION", matches = "1")
class KafkaIntegrationTest {

    private static final String URN = "urn:babel:orders:created";
    private static final Duration DEADLINE = Duration.ofSeconds(60);

    private static String brokers() {
        String value = System.getenv("BQ_KAFKA_BROKERS");
        return value == null || value.isBlank() ? "localhost:9092" : value;
    }

    private static void createTopics(String... topics) throws Exception {
        createTopics(1, topics);
    }

    private static void createTopics(int partitions, String... topics) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", brokers());
        try (AdminClient admin = AdminClient.create(props)) {
            List<NewTopic> newTopics = new ArrayList<>();
            for (String topic : topics) {
                newTopics.add(new NewTopic(topic, partitions, (short) 1));
            }
            admin.createTopics(newTopics).all().get();
        }
    }

    private static KafkaProducer<byte[], byte[]> producer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }

    private static KafkaConsumer<byte[], byte[]> consumer(String group, String... topics) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topics));
        return consumer;
    }

    /** Reads {@code dlq} with a plain, separate consumer until one record arrives or the deadline passes. */
    private static ConsumerRecord<byte[], byte[]> awaitDlqRecord(String dlq) {
        try (KafkaConsumer<byte[], byte[]> reader = consumer("bq-it-dlq-" + UUID.randomUUID(), dlq)) {
            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (System.nanoTime() < stop) {
                for (ConsumerRecord<byte[], byte[]> record : reader.poll(Duration.ofMillis(500))) {
                    return record;
                }
            }
        }
        throw new AssertionError("no record reached " + dlq + " within " + DEADLINE);
    }

    /**
     * Reads the first {@code count} records of {@code topic} with a plain, separate consumer (no transport logic,
     * no shared group state) and returns them in offset order.
     */
    private static List<ConsumerRecord<byte[], byte[]>> readRecords(String topic, int count) {
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> reader = consumer("bq-it-read-" + UUID.randomUUID(), topic)) {
            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (records.size() < count && System.nanoTime() < stop) {
                for (ConsumerRecord<byte[], byte[]> record : reader.poll(Duration.ofMillis(500))) {
                    records.add(record);
                }
            }
        }
        assertTrue(records.size() >= count,
            topic + " holds " + records.size() + " record(s), want at least " + count);
        return records;
    }

    /** A null key stays null, an empty key stays empty and a non-empty key stays equal - never one for another. */
    private static void assertSameKey(String hop, byte[] expected, byte[] actual) {
        if (expected == null) {
            assertNull(actual, hop + ": a null key must stay null");
        } else {
            assertNotNull(actual, hop + ": a non-null key must not become null");
            assertArrayEquals(expected, actual, hop + ": the key must be byte-identical");
        }
    }

    /**
     * Contract §6.5 "Record key on republish": seeds one record with {@code key}, fails it through a retry tier into
     * the DLQ, then redrives it (dry-run restore first, then for real onto a sandbox topic), reading every hop back
     * from the broker and asserting its key.
     */
    private static void assertKeySurvivesRetryDlqAndRedrive(byte[] key) throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String work = "bq-it-key-" + suffix;
        String sandbox = work + ".sandbox";
        RetryTopics topology = RetryTopics.forTopic(work).tier(Duration.ofSeconds(1)).build();
        String retry = topology.tiers().get(0).topic();
        String dlq = topology.dlqTopic();
        createTopics(work, retry, dlq, sandbox);

        Envelope seed = EnvelopeCodec.make(URN, Map.of("order_id", 7), work, "trace-it-key");
        byte[] body = EnvelopeCodec.encode(seed).getBytes(StandardCharsets.UTF_8);
        AtomicInteger calls = new AtomicInteger();
        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> rawConsumer = consumer("bq-it-group-" + suffix, work, retry)) {
            com.babelqueue.kafka.KafkaConsumer worker = com.babelqueue.kafka.KafkaConsumer.builder(rawConsumer)
                .producer(producer)
                .retryTopics(topology)
                .maxTries(2)
                .pollTimeout(Duration.ofMillis(500))
                .handler(URN, (envelope, record) -> {
                    calls.incrementAndGet();
                    throw new IllegalStateException("boom");
                })
                .build();

            producer.send(new ProducerRecord<>(
                work, null, seed.meta().createdAt(), key, body, KafkaHeaders.of(seed))).get();

            // maxTries=2: the first failure goes to the retry tier, the second one to the DLQ.
            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (calls.get() < 2 && System.nanoTime() < stop) {
                worker.poll();
            }
            assertEquals(2, calls.get(), "handler must run once per attempt up to maxTries");
            worker.poll(); // settle the terminal record (the DLQ write is confirmed before it returns)
        }

        assertSameKey("seeded record", key, readRecords(work, 1).get(0).key());
        assertSameKey("retry tier republish", key, readRecords(retry, 1).get(0).key());
        assertSameKey("DLQ write", key, readRecords(dlq, 1).get(0).key());

        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> opsConsumer = consumer("bq-it-ops-" + suffix, dlq)) {
            KafkaRedriveTransport transport =
                new KafkaRedriveTransport(opsConsumer, producer, Duration.ofSeconds(2));

            // Dry run: the record is popped and restored verbatim onto the DLQ. An empty run (group still
            // joining) has no side effects, so it is simply repeated until it saw the record.
            long stop = System.nanoTime() + DEADLINE.toNanos();
            Redrive.Result dry = Redrive.redrive(transport, dlq, Redrive.Options.all().dryRun(true));
            while (dry.items().isEmpty() && System.nanoTime() < stop) {
                dry = Redrive.redrive(transport, dlq, Redrive.Options.all().dryRun(true));
            }
            assertEquals(1, dry.items().size(), "the dry run must see exactly the dead-lettered record");
            assertSameKey("dry-run restore", key, readRecords(dlq, 2).get(1).key());

            // Real redrive: drains the restored record (the group is past the original) onto the sandbox topic.
            Redrive.Result moved = Redrive.redrive(transport, dlq, Redrive.Options.all().toQueue(sandbox));
            while (moved.redriven() == 0 && System.nanoTime() < stop) {
                moved = Redrive.redrive(transport, dlq, Redrive.Options.all().toQueue(sandbox));
            }
            assertEquals(1, moved.redriven());
        }
        assertSameKey("redrive", key, readRecords(sandbox, 1).get(0).key());
    }

    /**
     * ADR-0044: an unmapped URN under {@code fail} with no DLQ is redelivered (the partition is rewound on each failed
     * delivery) until max-tries, then committed and dropped with one warning, so the record behind it is still consumed.
     */
    @Test
    void unknownUrnUnderFailIsBoundedAndTheNextRecordIsStillConsumed() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String work = "bq-it-unknown-" + suffix;
        createTopics(work);
        Envelope unknown = EnvelopeCodec.make("urn:babel:unmapped:thing", Map.of("n", 1), work, "trace-it-unknown");
        Envelope known = EnvelopeCodec.make(URN, Map.of("n", 2), work, "trace-it-known");
        List<String> warnings = new ArrayList<>();
        AtomicInteger handled = new AtomicInteger();
        AtomicInteger unknownDeliveries = new AtomicInteger();
        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> rawConsumer = consumer("bq-it-group-" + suffix, work)) {
            com.babelqueue.kafka.KafkaConsumer worker = com.babelqueue.kafka.KafkaConsumer.builder(rawConsumer)
                .maxTries(3)
                .pollTimeout(Duration.ofMillis(500))
                .warnSink(warnings::add)
                .onError((error, envelope, record) -> unknownDeliveries.incrementAndGet())
                .handler(URN, (envelope, record) -> handled.incrementAndGet())
                .build();
            for (Envelope seed : List.of(unknown, known)) {
                producer.send(new ProducerRecord<>(work, null, seed.meta().createdAt(), null,
                    EnvelopeCodec.encode(seed).getBytes(StandardCharsets.UTF_8), KafkaHeaders.of(seed))).get();
            }

            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (handled.get() < 1 && System.nanoTime() < stop) {
                try {
                    worker.poll();
                } catch (com.babelqueue.UnknownUrnException expectedBelowTheCap) {
                    // delivery 1 and 2 raise; the partition is rewound so the record comes back
                }
            }
        }
        assertEquals(1, handled.get(), "the record behind the unmapped URN must be consumed (partition not stuck)");
        assertEquals(3, unknownDeliveries.get(), "the unmapped URN is delivered exactly max-tries times");
        assertEquals(1, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).contains("reason=unknown_urn") && warnings.get(0).contains("queue=" + work)
            && warnings.get(0).contains("meta_id=" + unknown.meta().id()), warnings.get(0));
    }

    /**
     * Regression: an unmapped URN below max-tries used to raise from the middle of the batch, so the records of the other
     * partitions that the same poll returned were never handled and (the fetch position having moved on) never came back.
     */
    @Test
    void unknownUrnBelowTheCapDoesNotLoseTheRecordsOfOtherPartitions() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String work = "bq-it-batch-" + suffix;
        createTopics(3, work);
        Envelope unknown = EnvelopeCodec.make("urn:babel:unmapped:thing", Map.of("n", 1), work, "trace-it-batch");
        List<String> warnings = new ArrayList<>();
        AtomicInteger handled = new AtomicInteger();
        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> rawConsumer = consumer("bq-it-group-" + suffix, work)) {
            // Everything is on the topic before the first poll, so one poll can return all three partitions.
            for (int partition : new int[] {0, 1, 2}) {
                for (int n = 0; n < 3; n++) {
                    Envelope seed = partition == 1 && n == 0 ? unknown
                        : EnvelopeCodec.make(URN, Map.of("n", n), work, "trace-it-p" + partition);
                    producer.send(new ProducerRecord<>(work, partition, seed.meta().createdAt(), null,
                        EnvelopeCodec.encode(seed).getBytes(StandardCharsets.UTF_8), KafkaHeaders.of(seed))).get();
                }
            }
            com.babelqueue.kafka.KafkaConsumer worker = com.babelqueue.kafka.KafkaConsumer.builder(rawConsumer)
                .maxTries(3)
                .pollTimeout(Duration.ofMillis(500))
                .warnSink(warnings::add)
                .handler(URN, (envelope, record) -> handled.incrementAndGet())
                .build();

            long stop = System.nanoTime() + DEADLINE.toNanos();
            while ((handled.get() < 8 || warnings.isEmpty()) && System.nanoTime() < stop) {
                try {
                    worker.poll();
                } catch (com.babelqueue.UnknownUrnException expectedBelowTheCap) {
                    // raised after the batch; the rewound partition comes back on the next poll
                }
            }
        }
        // 3 + 3 records on partitions 0 and 2, plus the 2 behind the unmapped URN on partition 1.
        assertEquals(8, handled.get(), "no record of any partition may be lost");
        assertEquals(1, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).contains("reason=unknown_urn"), warnings.get(0));
    }

    /** ADR-0044: a failing handler with no retry tiers and no DLQ is retried in place, then dropped with one warning. */
    @Test
    void failingHandlerWithoutTiersIsBoundedAndTheNextRecordIsStillConsumed() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String work = "bq-it-notiers-" + suffix;
        createTopics(work);
        Envelope failing = EnvelopeCodec.make(URN, Map.of("n", 1), work, "trace-it-fail");
        Envelope healthy = EnvelopeCodec.make(URN, Map.of("n", 2), work, "trace-it-ok");
        List<String> warnings = new ArrayList<>();
        AtomicInteger failures = new AtomicInteger();
        AtomicInteger succeeded = new AtomicInteger();
        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> rawConsumer = consumer("bq-it-group-" + suffix, work)) {
            com.babelqueue.kafka.KafkaConsumer worker = com.babelqueue.kafka.KafkaConsumer.builder(rawConsumer)
                .maxTries(3)
                .pollTimeout(Duration.ofMillis(500))
                .warnSink(warnings::add)
                .handler(URN, (envelope, record) -> {
                    if ("trace-it-fail".equals(envelope.traceId())) {
                        failures.incrementAndGet();
                        throw new IllegalStateException("boom");
                    }
                    succeeded.incrementAndGet();
                })
                .build();
            for (Envelope seed : List.of(failing, healthy)) {
                producer.send(new ProducerRecord<>(work, null, seed.meta().createdAt(), null,
                    EnvelopeCodec.encode(seed).getBytes(StandardCharsets.UTF_8), KafkaHeaders.of(seed))).get();
            }

            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (succeeded.get() < 1 && System.nanoTime() < stop) {
                worker.poll();
            }
        }
        assertEquals(1, succeeded.get(), "the record behind the failing one must be consumed (partition not stuck)");
        assertEquals(3, failures.get(), "the failing record is delivered exactly max-tries times");
        assertEquals(1, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).contains("reason=exhausted") && warnings.get(0).contains("attempts=3")
            && warnings.get(0).contains("meta_id=" + failing.meta().id()), warnings.get(0));
    }

    @Test
    void nullRecordKeySurvivesRetryDlqAndRedrive() throws Exception {
        assertKeySurvivesRetryDlqAndRedrive(null);
    }

    @Test
    void emptyRecordKeySurvivesRetryDlqAndRedrive() throws Exception {
        assertKeySurvivesRetryDlqAndRedrive(new byte[0]);
    }

    @Test
    void nonEmptyRecordKeySurvivesRetryDlqAndRedrive() throws Exception {
        assertKeySurvivesRetryDlqAndRedrive("order-1042".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void handlerErrorRetriesThenDeadLettersAfterMaxTries() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String work = "bq-it-orders-" + suffix;
        RetryTopics topology = RetryTopics.forTopic(work).tier(Duration.ofSeconds(1)).build();
        String retry = topology.tiers().get(0).topic();
        String dlq = topology.dlqTopic();
        createTopics(work, retry, dlq);

        AtomicInteger calls = new AtomicInteger();
        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> rawConsumer = consumer("bq-it-group-" + suffix, work, retry)) {
            com.babelqueue.kafka.KafkaConsumer worker = com.babelqueue.kafka.KafkaConsumer.builder(rawConsumer)
                .producer(producer)
                .retryTopics(topology)
                .maxTries(3)
                .pollTimeout(Duration.ofMillis(500))
                .handler(URN, (envelope, record) -> {
                    calls.incrementAndGet();
                    throw new IllegalStateException("boom");
                })
                .build();

            KafkaPublisher.create(producer, topology).publish(URN, Map.of("order_id", 7), "trace-it-1");

            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (calls.get() < 3 && System.nanoTime() < stop) {
                worker.poll();
            }
            assertEquals(3, calls.get(), "handler must run once per attempt up to maxTries");
            // One more poll settles the terminal record (DLQ write is confirmed before it returns).
            worker.poll();
        }

        ConsumerRecord<byte[], byte[]> dead = awaitDlqRecord(dlq);
        Envelope envelope = EnvelopeCodec.decode(new String(dead.value(), StandardCharsets.UTF_8));
        assertNotNull(envelope.deadLetter(), "DLQ envelope must carry a dead_letter block");
        assertEquals("failed", envelope.deadLetter().reason());
        assertEquals(work, envelope.deadLetter().originalQueue());
        assertEquals("trace-it-1", envelope.traceId());
        assertEquals(URN, EnvelopeCodec.urn(envelope));
    }

    @Test
    void schemaVersionGateRejectionForwardsRawBodyToDlq() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String work = "bq-it-gate-" + suffix;
        RetryTopics topology = RetryTopics.forTopic(work).tier(Duration.ofSeconds(1)).build();
        String dlq = topology.dlqTopic();
        createTopics(work, topology.tiers().get(0).topic(), dlq);

        // Body is deliberately not a valid v1 envelope: the gate must reject on the header alone (§6.7).
        byte[] body = "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"future\":true}"
            .getBytes(StandardCharsets.UTF_8);
        AtomicInteger handled = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        try (KafkaProducer<byte[], byte[]> producer = producer();
             KafkaConsumer<byte[], byte[]> rawConsumer = consumer("bq-it-group-" + suffix, work)) {
            com.babelqueue.kafka.KafkaConsumer worker = com.babelqueue.kafka.KafkaConsumer.builder(rawConsumer)
                .producer(producer)
                .retryTopics(topology)
                .pollTimeout(Duration.ofMillis(500))
                .onError((error, env, record) -> rejected.incrementAndGet())
                .handler(URN, (envelope, record) -> handled.incrementAndGet())
                .build();

            List<Header> headers = List.of(
                new RecordHeader(KafkaHeaders.JOB, URN.getBytes(StandardCharsets.UTF_8)),
                new RecordHeader(KafkaHeaders.SCHEMA_VERSION, "2".getBytes(StandardCharsets.UTF_8)));
            producer.send(new ProducerRecord<>(work, null, System.currentTimeMillis(), null, body, headers)).get();

            long stop = System.nanoTime() + DEADLINE.toNanos();
            while (rejected.get() == 0 && System.nanoTime() < stop) {
                worker.poll();
            }
            assertTrue(rejected.get() >= 1, "the gate must report the rejection");
        }

        ConsumerRecord<byte[], byte[]> dead = awaitDlqRecord(dlq);
        assertArrayEquals(body, dead.value(), "the raw body must reach the DLQ unmodified");
        Header version = dead.headers().lastHeader(KafkaHeaders.SCHEMA_VERSION);
        assertNotNull(version);
        assertEquals("2", new String(version.value(), StandardCharsets.UTF_8));
        assertEquals(0, handled.get(), "a gate-rejected record must never reach a handler");
    }
}
