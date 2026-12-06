package com.babelqueue.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import com.babelqueue.UnknownUrnException;
import com.babelqueue.UnknownUrnStrategy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

/**
 * ADR-0044: a record the consumer would dead-letter but cannot (no {@code <topic>.dlq}) is committed and dropped with
 * exactly one warning, and an unmapped URN under {@code fail} is bounded by max-tries instead of redelivering forever.
 */
class TerminalDropTest {

    private static final String URN = "urn:babel:orders:created";
    private static final TopicPartition TP = new TopicPartition("orders", 0);

    private final List<String> warnings = new ArrayList<>();

    private static Envelope envelope(int attempts) {
        Envelope base = EnvelopeCodec.make(URN, Map.of("order_id", 7), "orders", "trace-1");
        return new Envelope(base.job(), base.traceId(), base.data(), base.meta(), attempts, base.deadLetter());
    }

    private static ConsumerRecord<byte[], byte[]> recordFor(Envelope env, long offset) {
        byte[] value = EnvelopeCodec.encode(env).getBytes(StandardCharsets.UTF_8);
        Header[] headers = KafkaHeaders.of(env).toArray(new Header[0]);
        return new ConsumerRecord<>("orders", 0, offset, env.meta().createdAt(), TimestampType.CREATE_TIME,
            -1, value.length, null, value, new RecordHeaders(headers), Optional.empty());
    }

    private static ConsumerRecord<byte[], byte[]> rawRecord(byte[] value, String attemptsHeader, String version, long offset) {
        RecordHeaders headers = new RecordHeaders();
        if (attemptsHeader != null) {
            headers.add(KafkaHeaders.header(KafkaHeaders.ATTEMPTS, attemptsHeader));
        }
        if (version != null) {
            headers.add(KafkaHeaders.header(KafkaHeaders.SCHEMA_VERSION, version));
        }
        return new ConsumerRecord<>("orders", 0, offset, 0L, TimestampType.CREATE_TIME,
            -1, value.length, null, value, headers, Optional.empty());
    }

    @SuppressWarnings("unchecked")
    private static Consumer<byte[], byte[]> consumerWith(ConsumerRecord<byte[], byte[]> record) {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        when(consumer.poll(any())).thenReturn(new ConsumerRecords<>(Map.of(TP, List.of(record))));
        return consumer;
    }

    private static MockProducer<byte[], byte[]> producer() {
        return new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    }

    private static MockProducer<byte[], byte[]> failingProducer() {
        return new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata> send(
                org.apache.kafka.clients.producer.ProducerRecord<byte[], byte[]> record) {
                return java.util.concurrent.CompletableFuture.failedFuture(new RuntimeException("broker unavailable"));
            }
        };
    }

    private static RetryTopics tiersNoDlq() {
        return RetryTopics.forTopic("orders").tier(Duration.ofSeconds(5)).withoutDlq().build();
    }

    private static RetryTopics tiersAndDlq() {
        return RetryTopics.forTopic("orders").tier(Duration.ofSeconds(5)).build();
    }

    private KafkaConsumer.Builder builder(Consumer<byte[], byte[]> consumer) {
        return KafkaConsumer.builder(consumer).warnSink(warnings::add);
    }

    private void assertOneWarning(String... fragments) {
        assertEquals(1, warnings.size(), warnings.toString());
        for (String fragment : fragments) {
            assertTrue(warnings.get(0).contains(fragment), fragment + " missing in: " + warnings.get(0));
        }
    }

    @Test
    void exhaustedWithTiersAndNoDlqCommitsAndLogsExhausted() {
        Envelope env = envelope(2);
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(env, 7));
        MockProducer<byte[], byte[]> producer = producer();

        builder(consumer).producer(producer).retryTopics(tiersNoDlq()).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        assertEquals(0, producer.history().size());
        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(8)));
        assertOneWarning("Terminal drop:", "reason=exhausted", "meta_id=" + env.meta().id(), "trace_id=trace-1",
            "queue=orders", "attempts=3");
    }

    @Test
    void retryBelowTheCapDoesNotWarn() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(0), 7));

        builder(consumer).producer(producer()).retryTopics(tiersNoDlq()).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void deadLetterStrategyWithNoRetryTopicsAtAllCommitsAndLogsDeadLetterDisabled() {
        Envelope env = envelope(1);
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(env, 3));

        builder(consumer).unknownUrn(UnknownUrnStrategy.DEAD_LETTER).build().poll();

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(4)));
        assertOneWarning("reason=dead_letter_disabled", "meta_id=" + env.meta().id(), "trace_id=trace-1",
            "queue=orders", "attempts=1");
    }

    @Test
    void poisonWithNoDlqCommitsAndLogsDeadLetterDisabledWithEmptyIds() {
        Consumer<byte[], byte[]> consumer = consumerWith(rawRecord("not-json".getBytes(StandardCharsets.UTF_8), "2", null, 4));

        builder(consumer).producer(producer()).retryTopics(tiersNoDlq()).build().poll();

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(5)));
        assertOneWarning("reason=dead_letter_disabled", "meta_id= ", "trace_id= ", "queue=orders", "attempts=2");
    }

    @Test
    void versionGatedRecordWithNoDlqTakesItsIdsFromTheHeadersNotFromTheBody() {
        Envelope env = envelope(0);
        byte[] body = EnvelopeCodec.encode(env).getBytes(StandardCharsets.UTF_8);
        RecordHeaders headers = new RecordHeaders();
        headers.add(KafkaHeaders.header(KafkaHeaders.SCHEMA_VERSION, "2"));
        headers.add(KafkaHeaders.header(KafkaHeaders.MESSAGE_ID, "header-id"));
        headers.add(KafkaHeaders.header(KafkaHeaders.TRACE_ID, "header-trace"));
        Consumer<byte[], byte[]> consumer = consumerWith(new ConsumerRecord<>("orders", 0, 8L, 0L,
            TimestampType.CREATE_TIME, -1, body.length, null, body, headers, Optional.empty()));

        builder(consumer).build().poll();

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(9)));
        assertOneWarning("reason=dead_letter_disabled", "meta_id=header-id", "trace_id=header-trace", "queue=orders");
        assertTrue(!warnings.get(0).contains(env.meta().id()), "the body must not be decoded for the log: " + warnings.get(0));
        assertTrue(!warnings.get(0).contains("attempts="), warnings.get(0));
    }

    @Test
    void versionGatedRecordWithoutIdHeadersLogsEmptyIds() {
        byte[] body = EnvelopeCodec.encode(envelope(0)).getBytes(StandardCharsets.UTF_8);
        Consumer<byte[], byte[]> consumer = consumerWith(rawRecord(body, null, "2", 8));

        builder(consumer).build().poll();

        assertOneWarning("reason=dead_letter_disabled", "meta_id= ", "trace_id= ", "queue=orders");
    }

    @Test
    void aDlqWriteIsNotADrop() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 7));
        MockProducer<byte[], byte[]> producer = producer();

        builder(consumer).producer(producer).retryTopics(tiersAndDlq()).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        assertEquals("orders.dlq", producer.history().get(0).topic());
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void explicitDeleteDoesNotWarn() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(0), 8));

        builder(consumer).unknownUrn(UnknownUrnStrategy.DELETE).build().poll();

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(9)));
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void theWarningIsWrittenOnlyAfterTheCommitSucceeded() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 7));
        doThrow(new IllegalStateException("commit failed")).when(consumer).commitSync(any(Map.class));

        KafkaConsumer worker = builder(consumer).producer(producer()).retryTopics(tiersNoDlq()).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("boom"); })
            .build();

        assertThrows(IllegalStateException.class, worker::poll);
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void aThrowingWarnSinkNeverReachesTheSettlePath() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 7));

        KafkaConsumer.builder(consumer).warnSink(message -> { throw new IllegalStateException("sink down"); })
            .producer(producer()).retryTopics(tiersNoDlq()).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(8)));
        verify(consumer, never()).seek(any(), anyLong());
    }

    // -- unmapped URN under fail is bounded ------------------------------------------------

    @Test
    void unknownUrnFailRedeliversBelowTheCapThenDropsWithTheLogAndCommits() {
        Envelope env = envelope(0);
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(env, 3));
        List<Throwable> errors = new ArrayList<>();
        KafkaConsumer worker = builder(consumer).maxTries(3).onError((error, e, r) -> errors.add(error)).build();

        assertThrows(UnknownUrnException.class, worker::poll); // delivery 1: counted 1
        assertThrows(UnknownUrnException.class, worker::poll); // delivery 2: counted 2
        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer, times(2)).seek(TP, 3L);
        assertTrue(warnings.isEmpty(), warnings.toString());

        worker.poll(); // delivery 3: counted 3 == maxTries -> terminal drop

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(4)));
        assertOneWarning("reason=unknown_urn", "meta_id=" + env.meta().id(), "trace_id=trace-1", "queue=orders",
            "attempts=3");
        assertEquals(3, errors.size());
        assertTrue(errors.stream().allMatch(UnknownUrnException.class::isInstance));
    }

    @Test
    void unknownUrnFailAtTheCapGoesToTheDlqWhenConfigured() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(0), 3));
        MockProducer<byte[], byte[]> producer = producer();
        KafkaConsumer worker = builder(consumer).producer(producer).retryTopics(tiersAndDlq()).maxTries(2).build();

        assertThrows(UnknownUrnException.class, worker::poll);
        worker.poll();

        assertEquals(1, producer.history().size());
        assertEquals("orders.dlq", producer.history().get(0).topic());
        Envelope dead = EnvelopeCodec.decode(new String(producer.history().get(0).value(), StandardCharsets.UTF_8));
        assertEquals("unknown_urn", dead.deadLetter().reason());
        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(4)));
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void unknownUrnFailCountsTheAttemptsTheRecordAlreadyCarries() {
        // bq-attempts 2 with max-tries 3: the first delivery here is already counted 3 -> settled at once.
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 5));

        builder(consumer).maxTries(3).build().poll();

        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(6)));
        verify(consumer, never()).seek(any(), anyLong());
        assertOneWarning("reason=unknown_urn", "attempts=3");
    }

    @Test
    void unknownUrnFailAtTheCapKeepsTheRecordWhenTheDlqWriteFails() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 5));
        KafkaConsumer worker = builder(consumer).producer(failingProducer()).retryTopics(tiersAndDlq()).maxTries(3).build();

        worker.poll(); // DLQ write fails: nothing committed, rewound, no drop logged
        worker.poll(); // and it is tried again, never dropped

        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer, times(2)).seek(TP, 5L);
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void unknownUrnReleaseAndDeadLetterStrategiesAreUnaffectedByTheBound() {
        Consumer<byte[], byte[]> release = consumerWith(recordFor(envelope(0), 1));
        MockProducer<byte[], byte[]> producer = producer();
        builder(release).producer(producer).retryTopics(tiersNoDlq()).unknownUrn(UnknownUrnStrategy.RELEASE).build().poll();

        assertEquals("orders.retry.1", producer.history().get(0).topic());
        verify(release).commitSync(Map.of(TP, new OffsetAndMetadata(2)));
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    // -- the batch survives an unmapped URN below the cap ------------------------------------

    @Test
    void unknownUrnBelowTheCapDoesNotSkipTheOtherPartitionsOfTheBatch() {
        TopicPartition p0 = new TopicPartition("orders", 0);
        TopicPartition p1 = new TopicPartition("orders", 1);
        TopicPartition p2 = new TopicPartition("orders", 2);
        Envelope unknown = EnvelopeCodec.make("urn:babel:unmapped:thing", Map.of("n", 1), "orders", "trace-u");
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> batch = new java.util.LinkedHashMap<>();
        batch.put(p1, List.of(onPartition(unknown, 1, 0), onPartition(envelope(0), 1, 1)));
        batch.put(p0, List.of(onPartition(envelope(0), 0, 0), onPartition(envelope(0), 0, 1)));
        batch.put(p2, List.of(onPartition(envelope(0), 2, 0), onPartition(envelope(0), 2, 1), onPartition(envelope(0), 2, 2)));
        @SuppressWarnings("unchecked")
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        when(consumer.poll(any())).thenReturn(new ConsumerRecords<>(batch));
        AtomicInteger handled = new AtomicInteger();

        KafkaConsumer worker = builder(consumer).maxTries(3).handler(URN, (e, r) -> handled.incrementAndGet()).build();

        assertThrows(UnknownUrnException.class, worker::poll); // raised, but only after the whole batch
        assertEquals(5, handled.get(), "every record of the other partitions must be handled, none lost");
        verify(consumer).commitSync(Map.of(p0, new OffsetAndMetadata(1)));
        verify(consumer).commitSync(Map.of(p0, new OffsetAndMetadata(2)));
        verify(consumer).commitSync(Map.of(p2, new OffsetAndMetadata(3)));
        verify(consumer).seek(p1, 0L);
        verify(consumer, never()).commitSync(Map.of(p1, new OffsetAndMetadata(1)));
        verify(consumer, never()).commitSync(Map.of(p1, new OffsetAndMetadata(2))); // p1's later record is skipped
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    private static ConsumerRecord<byte[], byte[]> onPartition(Envelope env, int partition, long offset) {
        byte[] value = EnvelopeCodec.encode(env).getBytes(StandardCharsets.UTF_8);
        Header[] headers = KafkaHeaders.of(env).toArray(new Header[0]);
        return new ConsumerRecord<>("orders", partition, offset, env.meta().createdAt(), TimestampType.CREATE_TIME,
            -1, value.length, null, value, new RecordHeaders(headers), Optional.empty());
    }

    // -- a failing handler without retry tiers is bounded in place (ADR-0044) ----------------

    @Test
    void failingHandlerWithoutTiersAndWithoutDlqRetriesInPlaceThenDropsWithTheLog() {
        Envelope env = envelope(0);
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(env, 3));
        AtomicInteger calls = new AtomicInteger();
        KafkaConsumer worker = builder(consumer).maxTries(3)
            .handler(URN, (e, r) -> { calls.incrementAndGet(); throw new IllegalStateException("boom"); })
            .build();

        worker.poll(); // delivery 1
        worker.poll(); // delivery 2: no raise, no commit, no log
        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer, times(2)).seek(TP, 3L);
        assertTrue(warnings.isEmpty(), warnings.toString());

        worker.poll(); // delivery 3 == maxTries -> terminal drop

        assertEquals(3, calls.get());
        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(4)));
        assertOneWarning("reason=exhausted", "meta_id=" + env.meta().id(), "trace_id=trace-1", "queue=orders", "attempts=3");
    }

    @Test
    void failingHandlerWithoutTiersButWithADlqIsNotDeadLetteredOnTheFirstFailure() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(0), 3));
        MockProducer<byte[], byte[]> producer = producer();
        RetryTopics dlqOnly = RetryTopics.forTopic("orders").build();
        KafkaConsumer worker = builder(consumer).producer(producer).retryTopics(dlqOnly).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("boom"); })
            .build();

        worker.poll();
        worker.poll();
        assertEquals(0, producer.history().size(), "no DLQ write below max-tries");
        verify(consumer, never()).commitSync(any(Map.class));

        worker.poll(); // at max-tries: the DLQ write, then commit

        assertEquals(1, producer.history().size());
        assertEquals("orders.dlq", producer.history().get(0).topic());
        Envelope dead = EnvelopeCodec.decode(new String(producer.history().get(0).value(), StandardCharsets.UTF_8));
        assertEquals("failed", dead.deadLetter().reason());
        assertEquals(3, dead.deadLetter().attempts(), "the counted attempts");
        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(4)));
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void failingHandlerWithoutTiersKeepsTheRecordWhenTheDlqWriteFailsAtTheCap() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 5)); // carries 2 attempts: capped at once
        KafkaConsumer worker = builder(consumer).producer(failingProducer()).retryTopics(RetryTopics.forTopic("orders").build())
            .maxTries(3).handler(URN, (e, r) -> { throw new IllegalStateException("boom"); }).build();

        worker.poll();
        worker.poll();

        verify(consumer, never()).commitSync(any(Map.class));
        verify(consumer, times(2)).seek(TP, 5L);
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void aSuccessfulRedeliveryClearsTheInPlaceCounter() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(0), 3));
        AtomicInteger calls = new AtomicInteger();
        KafkaConsumer worker = builder(consumer).maxTries(3)
            .handler(URN, (e, r) -> {
                if (calls.incrementAndGet() != 2) {
                    throw new IllegalStateException("boom");
                }
            })
            .build();

        worker.poll(); // fails (1)
        worker.poll(); // succeeds -> committed, counter cleared
        worker.poll(); // fails (1 again, not 3)
        worker.poll(); // fails (2): still below the cap, so nothing is dropped

        verify(consumer, times(1)).commitSync(Map.of(TP, new OffsetAndMetadata(4)));
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void delayWithoutTiersStillRaises() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(0), 3));
        KafkaConsumer worker = builder(consumer).unknownUrn(UnknownUrnStrategy.RELEASE).build();

        assertThrows(com.babelqueue.BabelQueueException.class, worker::poll);
    }

    // -- the DLQ record survives a handler message the encoder would refuse (core >= 1.17) -----

    @Test
    void anUnpairedSurrogateInAHandlerMessageNeverStopsTheDlqWrite() {
        Consumer<byte[], byte[]> consumer = consumerWith(recordFor(envelope(2), 7));
        MockProducer<byte[], byte[]> producer = producer();

        builder(consumer).producer(producer).retryTopics(tiersAndDlq()).maxTries(3)
            .handler(URN, (e, r) -> { throw new IllegalStateException("bad \ud800 text and \udc00 end"); })
            .build().poll();

        assertEquals(1, producer.history().size());
        Envelope dead = EnvelopeCodec.decode(new String(producer.history().get(0).value(), StandardCharsets.UTF_8));
        assertEquals("bad \ufffd text and \ufffd end", dead.deadLetter().error());
        verify(consumer).commitSync(Map.of(TP, new OffsetAndMetadata(8)));
    }

    @Test
    void safeTextReplacesOnlyUnpairedSurrogates() {
        assertEquals(null, KafkaConsumer.safeText(null));
        assertEquals("plain", KafkaConsumer.safeText("plain"));
        assertEquals("pair \ud83d\ude00 kept", KafkaConsumer.safeText("pair \ud83d\ude00 kept"));
        assertEquals("\ufffd", KafkaConsumer.safeText("\ud800"));
        assertEquals("\ufffd", KafkaConsumer.safeText("\udc00"));
        assertEquals("\ufffd\ufffd", KafkaConsumer.safeText("\udc00\ud800"));
        assertEquals("a\ufffdb\ud83d\ude00", KafkaConsumer.safeText("a\ud800b\ud83d\ude00"));
    }

    @Test
    void aDeferredUnknownUrnIsNotCarriedIntoTheNextPollWhenAnotherExceptionLeavesTheBatch() {
        TopicPartition p0 = new TopicPartition("orders", 0);
        TopicPartition p1 = new TopicPartition("orders", 1);
        Envelope unknown = EnvelopeCodec.make("urn:babel:unmapped:thing", Map.of("n", 1), "orders", "trace-u");
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> misconfigured = new java.util.LinkedHashMap<>();
        misconfigured.put(p0, List.of(onPartition(unknown, 0, 0)));
        // A failing handler at the cap with a DLQ topic but no producer: BabelQueueException (a misconfiguration).
        misconfigured.put(p1, List.of(onPartition(envelope(2), 1, 0)));
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> quiet = Map.of(p0, List.of(onPartition(envelope(0), 0, 5)));
        @SuppressWarnings("unchecked")
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        when(consumer.poll(any())).thenReturn(new ConsumerRecords<>(misconfigured), new ConsumerRecords<>(quiet));
        KafkaConsumer worker = builder(consumer).retryTopics(tiersAndDlq()).maxTries(3)
            .handler(URN, (e, r) -> {
                if (e.attempts() == 2) {
                    throw new IllegalStateException("boom");
                }
            })
            .build();

        assertThrows(com.babelqueue.BabelQueueException.class, worker::poll); // the misconfiguration wins

        int count = worker.poll(); // the next batch must not raise the previous batch's unmapped URN
        assertEquals(1, count);
    }
}
