package com.babelqueue.kafka;

import com.babelqueue.BabelQueueException;
import com.babelqueue.DeadLetterEvent;
import com.babelqueue.DeadLetterObserver;
import com.babelqueue.DeadLetters;
import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import com.babelqueue.PoisonRecord;
import com.babelqueue.UnknownUrnException;
import com.babelqueue.UnknownUrnStrategy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

/**
 * Consumes a Kafka work topic in <strong>process-then-commit</strong> mode (manual commit,
 * at-least-once): each record is decoded, validated, routed to the handler for its URN (read
 * from the {@code bq-job} header), and its offset committed only after the handler returns. A
 * throwing handler routes the envelope to a {@code <topic>.retry.<n>} tier with
 * {@code bq-attempts + 1} (the SDK-owned retry, §6.5), then commits so the partition advances;
 * once max-tries is reached the envelope goes to {@code <topic>.dlq} with a {@code dead_letter}
 * block. Kafka exposes no native delivery count, so the {@code bq-attempts} header is the
 * authoritative counter (the body's {@code attempts} is the fallback for non-BabelQueue records).
 *
 * <p>Every retry-tier / DLQ write (handler failure, poison body, unmapped URN) is awaited
 * and the offset is committed only once the broker confirmed it. If the write fails, nothing is committed, the
 * partition is rewound ({@code seek}) to the failed record, the rest of that partition's batch is skipped and the
 * failure goes to {@code onError}; the record is redelivered on the next poll, never lost.
 *
 * <p>An undecodable (poison) body is exactly what Go's typed {@code Decode} rejects (see {@link EnvelopeShape}): not
 * one well-formed JSON object (a bare {@code null} is fine), or a typed envelope member of the wrong JSON type — e.g.
 * {@code meta.id: 5}, {@code meta.created_at: "2026"}, a fractional {@code attempts}, {@code dead_letter.attempts: "3"}.
 * It is dead-lettered per ADR-0035 (§6.5): a body that is a strict JSON object is spliced (its own members kept
 * verbatim), anything else is wrapped as {@code {"raw": <string>}} — plain text when valid UTF-8, otherwise base64 with
 * {@code "raw_encoding": "base64"} — and a {@code dead_letter} block with reason {@code poison} is attached (the record
 * key is preserved). A typed-valid envelope is <b>never</b> poison, even when it is not conformant ({@code data} missing, blank
 * {@code trace_id}, another body {@code schema_version}, empty {@code job}): like Go's {@code App}, the consume path does
 * not call {@link EnvelopeCodec#accepts} and routes it by URN. The §6.7 version-gate rejection below still forwards the
 * record raw.
 *
 * <p>Per §6.7 the {@code bq-schema-version} header is checked <b>before</b> the body is decoded: when it
 * is present, not blank (empty or ASCII-whitespace-only) and not exactly
 * {@link EnvelopeCodec#SCHEMA_VERSION} (compared as sent, no trimming), the record is never decoded and
 * the handler is never called — it goes down the poison path: {@code onError} (with a {@code null}
 * envelope), the raw record forwarded to {@code <topic>.dlq} (when configured), then the offset is
 * committed — but only after the DLQ write is <b>confirmed</b>. If it fails, nothing is committed, the
 * partition is rewound ({@code seek}) to the rejected record, the rest of that partition's batch is skipped and
 * the failure is reported to {@code onError}; the record is redelivered on the next poll and rejected again,
 * never lost and never handled. An absent or blank header changes nothing.
 *
 * <p>An optional {@link DeadLetterObserver} (ADR-0039 section 5.1) is called once per record the SDK itself
 * wrote to the DLQ topic — exhausted retry, unmapped URN under {@code dead_letter}, poison body, raw version-gated
 * body — after the broker confirmed the write. It is not called when the write fails, when a record is only
 * republished to a retry tier, or when no DLQ is configured; an observer failure never changes the settle outcome.
 *
 * <p><b>Terminal drop (ADR-0044).</b> When no {@code <topic>.dlq} is configured, a record the consumer would have
 * dead-lettered is committed and dropped, and every such drop writes exactly one warning through
 * {@link System.Logger} (logger name {@code com.babelqueue.kafka.KafkaConsumer}, level {@code WARNING}):
 * {@code Terminal drop: reason=<reason> meta_id=<meta.id> trace_id=<trace_id> queue=<topic> [attempts=<n>]}. The
 * {@code reason} is {@code exhausted} (a failing handler reached max-tries), {@code unknown_urn} (an unmapped URN under
 * {@code fail} reached max-tries) or {@code dead_letter_disabled} (the {@code dead_letter} strategy, a poison body or a
 * version-gated record, none of which can be written while the DLQ is off). {@code meta_id} and {@code trace_id} are
 * empty when the body is not an envelope; {@code attempts} is left out when unknown. The record is logged only after
 * its offset commit succeeded. An explicit {@code delete} and a retry below the cap do not warn.
 *
 * <p>An unmapped URN under {@code fail} is bounded: each delivery is counted per topic/partition/offset in this
 * process (on top of the {@code bq-attempts} the record carries); below max-tries the offset is not committed and the
 * partition is rewound so the record is redelivered on the next poll, at max-tries it goes to {@code <topic>.dlq}
 * ({@code reason: unknown_urn}) or is dropped as above, and the offset is committed, so the partition is never stuck
 * on it. Below max-tries {@link #poll()} still raises {@link UnknownUrnException}, but only <b>after</b> the rest of the
 * batch was processed (the rewound partition's remaining records are skipped, they are redelivered); every other
 * partition's records are handled and committed normally, so none is lost. {@link #run(BooleanSupplier)} does not
 * catch it: a caller that wants to keep consuming wraps {@code poll()} itself. The counter resets on restart.
 *
 * <p>Without retry tiers a failing handler is bounded the same way (ADR-0044): there is nothing to republish to, so the
 * record is redelivered in place (rewound, counted per offset) until max-tries; then it goes to {@code <topic>.dlq}
 * ({@code reason: failed}) or, with no DLQ, is committed and dropped ({@code reason: exhausted}). With tiers the
 * {@code bq-attempts} republish is the counter, as before. A delay or a {@code release} without tiers still raises
 * {@link BabelQueueException}.
 *
 * <p>Not thread-safe — a Kafka consumer is single-threaded by design; run one per thread.
 */
public final class KafkaConsumer {

    private static final System.Logger LOG = System.getLogger(KafkaConsumer.class.getName());

    /** The most unknown-URN offsets remembered at once; the oldest is forgotten first. */
    private static final int MAX_TRACKED_DELIVERIES = 10_000;

    /**
     * Notified of a poison record, an unmapped URN, a throwing handler, or a record rejected by
     * the §6.7 schema-version gate. {@code envelope} is {@code null} when the body was not decoded.
     */
    @FunctionalInterface
    public interface ErrorHandler {
        void onError(Throwable error, Envelope envelope, ConsumerRecord<byte[], byte[]> record);
    }

    private final Consumer<byte[], byte[]> consumer;
    private final Producer<byte[], byte[]> producer;
    private final Map<String, BabelHandler> handlers;
    private final RetryTopics retryTopics;
    private final int maxTries;
    private final String unknownUrn;
    private final ErrorHandler onError;
    private final Duration pollTimeout;
    private final DeadLetterObserver deadLetterObserver;
    private final java.util.function.Consumer<String> warnSink;
    /** In-place deliveries (unmapped URN under {@code fail}, a failing handler without tiers), keyed {@code topic:partition:offset}. */
    private final Map<String, Integer> deliveries = new LinkedHashMap<>();
    /** The first {@link UnknownUrnException} of the current batch, raised once the whole batch was processed. */
    private UnknownUrnException deferredUnknownUrn;

    private KafkaConsumer(Builder builder) {
        this.consumer = builder.consumer;
        this.producer = builder.producer;
        this.handlers = Map.copyOf(builder.handlers);
        this.retryTopics = builder.retryTopics;
        this.maxTries = builder.maxTries;
        this.unknownUrn = builder.unknownUrn;
        this.onError = builder.onError;
        this.pollTimeout = builder.pollTimeout;
        this.deadLetterObserver = builder.deadLetterObserver;
        this.warnSink = builder.warnSink != null ? builder.warnSink : message -> LOG.log(System.Logger.Level.WARNING, message);
    }

    public static Builder builder(Consumer<byte[], byte[]> consumer) {
        return new Builder(consumer);
    }

    /** Poll one batch, route + settle each record (process-then-commit). Returns the batch size. */
    public int poll() {
        ConsumerRecords<byte[], byte[]> records = consumer.poll(pollTimeout);
        int count = 0;
        // Partitions rewound because a DLQ/retry write could not be confirmed (gate reject, poison body,
        // retry-tier republish, terminal failure): the rest of their batch is skipped (it is redelivered
        // after the seek) so no later commit can move past the rewound record.
        Set<TopicPartition> rewound = new HashSet<>();
        deferredUnknownUrn = null;
        try {
            for (ConsumerRecord<byte[], byte[]> record : records) {
                count++;
                TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                if (!rewound.contains(tp) && !handle(record)) {
                    rewound.add(tp);
                }
            }
            UnknownUrnException deferred = deferredUnknownUrn;
            if (deferred != null) {
                // Raised only now: throwing mid-batch would skip every other partition's unprocessed records, and the
                // fetch position has already moved past them, so they would be lost.
                throw deferred;
            }
        } finally {
            // Never carried into the next poll: if another exception (a misconfiguration) left the batch first, that one
            // wins; the unmapped URN was already reported to onError and its partition rewound, so it comes back anyway.
            deferredUnknownUrn = null;
        }
        return count;
    }

    /** Poll while {@code shouldContinue} returns true. */
    public void run(BooleanSupplier shouldContinue) {
        while (shouldContinue.getAsBoolean()) {
            poll();
        }
    }

    /** Route + settle one record. Returns {@code false} when the partition was rewound to this record (an unconfirmed DLQ/retry write). */
    private boolean handle(ConsumerRecord<byte[], byte[]> record) {
        String declaredVersion = schemaVersionHeader(record);
        if (declaredVersion != null && !isBlankSchemaVersion(declaredVersion)
            && !declaredVersion.equals(Integer.toString(EnvelopeCodec.SCHEMA_VERSION))) {
            // §6.7: reject/quarantine WITHOUT decoding — never best-effort parse an unknown schema.
            BabelQueueException rejected = new BabelQueueException("Rejected a BabelQueue record with unsupported "
                + KafkaHeaders.SCHEMA_VERSION + " header '" + declaredVersion + "' (supported: "
                + EnvelopeCodec.SCHEMA_VERSION + "); body not decoded.");
            // A rejected record must never be lost: commit only once the DLQ write is confirmed; otherwise
            // rewind so the record is redelivered (and rejected again) instead of being skipped. Settle
            // first, report afterwards, so a throwing onError cannot bypass the commit/seek protection.
            Drop gateDrop;
            try {
                gateDrop = deadLetterRawConfirmed(record);
            } catch (Exception dlqFailure) {
                if (dlqFailure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
                report(rejected, null, record);
                report(new BabelQueueException("Could not dead-letter a record rejected by the "
                    + KafkaHeaders.SCHEMA_VERSION + " gate; offset not committed, partition rewound to offset "
                    + record.offset() + ".", dlqFailure), null, record);
                return false;
            }
            commit(record);
            warnTerminalDrop(gateDrop);
            report(rejected, null, record);
            return true;
        }

        String body = value(record);
        Throwable undecodable = EnvelopeShape.violation(body);
        Envelope decoded = null;
        if (undecodable == null) {
            try {
                decoded = reconcile(EnvelopeCodec.decode(body), record);
            } catch (RuntimeException | StackOverflowError decodeError) {
                // The shape scan mirrors Go's typed Decode; the core codec can still fail on a body Go accepts
                // (e.g. nesting deeper than its recursive parser carries -> StackOverflowError, an Error, not a
                // RuntimeException). Any decode failure is poison: it must be parked, never escape poll(), or the
                // same record is redelivered forever and wedges the partition.
                undecodable = decodeError;
            }
        }
        if (undecodable != null) {
            // Undecodable / poison body (§6.5): dead-letter it wrapped, with the original body preserved and
            // reason "poison". Settle first, report afterwards (also when settling throws), so a throwing
            // onError can never bypass the DLQ write / commit.
            Throwable cause = undecodable;
            try {
                return settle(record, null, () -> deadLetterPoison(record, cause),
                    "dead-letter an undecodable record");
            } finally {
                report(cause, null, record);
            }
        }
        Envelope envelope = decoded;

        String urn = urn(record, envelope);
        if (urn.isEmpty()) {
            // no_identity (ADR-0032 section 6): neither a usable job nor a usable urn alias (nor a bq-job header).
            // A message that cannot be routed is poison, not an unknown URN: dead-letter it, never call a handler.
            Throwable cause = new BabelQueueException(
                "Undecodable BabelQueue body: no job or urn identity (a non-string or blank job and urn).");
            try {
                return settle(record, null, () -> deadLetterPoison(record, cause),
                    "dead-letter a record with no identity");
            } finally {
                report(cause, null, record);
            }
        }
        BabelHandler handler = handlers.get(urn);
        if (handler == null) {
            return onUnknownUrn(record, envelope, urn);
        }

        try {
            handler.handle(envelope, record);
            commit(record);
            if (!deliveries.isEmpty()) {
                deliveries.remove(deliveryKey(record));
            }
        } catch (Exception error) {
            // Settle first, report afterwards (also when settling throws): a throwing onError must never
            // bypass the retry republish / DLQ write / commit.
            try {
                return settleHandlerFailure(record, envelope, error);
            } finally {
                report(error, envelope, record);
            }
        }
        return true;
    }

    /**
     * Run a retry/DLQ write that must be <b>confirmed</b> by the broker, then commit. If the write fails nothing is
     * committed: the partition is rewound ({@code seek}) to {@code record}, the failure is reported, and the record is
     * redelivered on the next poll — never lost. Returns {@code false} when rewound (the caller skips the rest of that
     * partition's batch). A {@link BabelQueueException} (misconfiguration, e.g. no producer) is not a write failure and
     * propagates unchanged. Settle first, report afterwards, so a throwing {@code onError} cannot bypass the seek.
     */
    private boolean settle(ConsumerRecord<byte[], byte[]> record, Envelope envelope, ConfirmedWrite write,
                           String action) {
        Drop drop;
        try {
            drop = write.run();
        } catch (BabelQueueException misconfigured) {
            throw misconfigured;
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
            report(new BabelQueueException("Could not " + action + "; offset not committed, partition rewound to offset "
                + record.offset() + ".", failure), envelope, record);
            return false;
        }
        commit(record);
        warnTerminalDrop(drop);
        return true;
    }

    /**
     * A broker-confirmed write that may fail with any checked or unchecked exception. It returns {@code null}, or the
     * {@link Drop} to log once the offset commit succeeded (the write was skipped because no DLQ topic is configured).
     */
    @FunctionalInterface
    private interface ConfirmedWrite {
        Drop run() throws Exception;
    }

    /** A terminal drop to log (ADR-0044): the record was committed and kept nowhere. {@code attempts < 0} = unknown. */
    private record Drop(String reason, String metaId, String traceId, String queue, int attempts) {
    }

    // -- attempt reconciliation -------------------------------------------------------------

    /** {@code bq-attempts} header is authoritative; the body {@code attempts} is the fallback. */
    private static Envelope reconcile(Envelope envelope, ConsumerRecord<byte[], byte[]> record) {
        int attempts = KafkaHeaders.integer(record.headers(), KafkaHeaders.ATTEMPTS, envelope.attempts());
        return attempts == envelope.attempts() ? envelope : envelope.withAttempts(attempts);
    }

    // -- routing / failure paths ------------------------------------------------------------

    /** Returns {@code false} when the partition was rewound because a DLQ/retry write failed. */
    private boolean onUnknownUrn(ConsumerRecord<byte[], byte[]> record, Envelope envelope, String urn) {
        switch (unknownUrn) {
            case UnknownUrnStrategy.DELETE -> {
                commit(record);
                return true;
            }
            case UnknownUrnStrategy.DEAD_LETTER -> {
                return settle(record, envelope,
                    () -> deadLetter(envelope, record, "unknown_urn", null, "dead_letter_disabled", envelope.attempts(),
                        envelope.attempts()),
                    "dead-letter a record with an unmapped URN");
            }
            case UnknownUrnStrategy.RELEASE -> {
                return settle(record, envelope, () -> {
                    republishRetry(record, envelope);
                    return null;
                }, "republish a record with an unmapped URN to its retry tier");
            }
            // FAIL (default): surface and do NOT commit — the record redelivers on the next poll, but only max-tries
            // times (ADR-0044): the deliveries are counted per offset in this process on top of the attempts the record
            // carries. At the cap the record goes to the DLQ or is dropped with a warning, and the offset is committed,
            // so the partition is never stuck on it.
            default -> {
                return failUnknownUrn(record, envelope, urn);
            }
        }
    }

    /** Returns {@code false} when the partition was rewound (below the cap, or an unconfirmed DLQ write). */
    private boolean failUnknownUrn(ConsumerRecord<byte[], byte[]> record, Envelope envelope, String urn) {
        UnknownUrnException error = new UnknownUrnException(urn);
        String key = deliveryKey(record);
        int seen = deliveries.getOrDefault(key, 0) + 1;
        int counted = Math.max(envelope.attempts(), 0) + seen;
        if (counted < maxTries) {
            rememberDelivery(key, seen);
            // Rewind so the uncommitted record really is redelivered on the next poll; settle first, report after.
            // The exception is raised by poll() once the whole batch is processed (see there).
            consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
            report(error, envelope, record);
            if (deferredUnknownUrn == null) {
                deferredUnknownUrn = error;
            }
            return false;
        }
        boolean settled;
        try {
            settled = settle(record, envelope,
                () -> deadLetter(envelope, record, "unknown_urn", error, "unknown_urn", counted, counted),
                "dead-letter a record with an unmapped URN");
        } finally {
            report(error, envelope, record);
        }
        if (settled) {
            deliveries.remove(key);
        }
        return settled;
    }

    private static String deliveryKey(ConsumerRecord<byte[], byte[]> record) {
        return record.topic() + ":" + record.partition() + ":" + record.offset();
    }

    private void rememberDelivery(String key, int seen) {
        deliveries.remove(key); // re-insert so the map keeps the most recently seen entry last
        deliveries.put(key, seen);
        if (deliveries.size() > MAX_TRACKED_DELIVERIES) {
            deliveries.remove(deliveries.keySet().iterator().next());
        }
    }

    /**
     * A failing handler (ADR-0044 decision 3). With retry tiers the republish carries the counter ({@code bq-attempts + 1}):
     * below max-tries it goes to the next tier, at max-tries to the DLQ (or, with none, a logged drop). Without tiers
     * there is nothing to republish to, so the record is redelivered in place: each delivery is counted per offset in
     * this process (on top of the attempts it carries), below max-tries the partition is rewound and the record comes
     * back on the next poll; at max-tries it is dead-lettered or, with no DLQ, committed and dropped with a warning.
     * Returns {@code false} when the partition was rewound (the caller skips the rest of its batch).
     */
    private boolean settleHandlerFailure(ConsumerRecord<byte[], byte[]> record, Envelope envelope, Throwable error) {
        if (retryTopics != null && retryTopics.hasTiers()) {
            return settle(record, envelope, () -> {
                if (envelope.attempts() + 1 < maxTries) {
                    republishRetry(record, envelope);
                    return null;
                }
                // Terminal: dead-letter, or (DLQ disabled) degrade to commit-and-drop with a warning (ADR-0044).
                return deadLetter(envelope, record, "failed", error, "exhausted", envelope.attempts() + 1,
                    envelope.attempts());
            }, "republish a failed record to its retry tier / DLQ");
        }
        String key = deliveryKey(record);
        int seen = deliveries.getOrDefault(key, 0) + 1;
        int counted = Math.max(envelope.attempts(), 0) + seen;
        if (counted < maxTries) {
            rememberDelivery(key, seen);
            consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
            return false;
        }
        boolean settled = settle(record, envelope,
            () -> deadLetter(envelope, record, "failed", error, "exhausted", counted, counted),
            "dead-letter a failed record");
        if (settled) {
            deliveries.remove(key);
        }
        return settled;
    }

    /** Republish the envelope to the next retry tier with {@code bq-attempts + 1} (§6.4–§6.5). */
    private void republishRetry(ConsumerRecord<byte[], byte[]> record, Envelope envelope) throws Exception {
        if (retryTopics == null || !retryTopics.hasTiers()) {
            throw new BabelQueueException("Kafka retry/release requires retry topics; none are configured.");
        }
        RetryTopics.Tier tier = retryTopics.tierForAttempt(envelope.attempts());
        Envelope bumped = envelope.withAttempts(envelope.attempts() + 1);
        List<Header> headers = KafkaHeaders.of(bumped);
        headers.add(KafkaHeaders.header(KafkaHeaders.DELAY, Long.toString(tier.delay().toMillis())));
        headers.add(KafkaHeaders.header(KafkaHeaders.ORIGINAL_TOPIC, originalTopic(record)));
        // Carry every non-bq-* header of the failed record (W3C traceparent, ADR-0028) through the retry hop, so the
        // trace stays one chain across the re-inject consumer (A7); bq-* headers are rebuilt above.
        for (Header incoming : record.headers()) {
            if (!incoming.key().startsWith("bq-")) {
                headers.add(new org.apache.kafka.common.header.internals.RecordHeader(incoming.key(), incoming.value()));
            }
        }
        // The retry-topic consumer waits until record.timestamp + tier, so timestamp = re-entry time.
        send(tier.topic(), record.key(), bumped, headers, System.currentTimeMillis());
    }

    /**
     * Dead-letter {@code envelope} (the {@code dead_letter.reason} is {@code reason}). With no DLQ topic nothing is
     * written and the {@link Drop} (reason {@code dropReason}, counted {@code attempts}) is returned to be logged once the
     * offset is committed; otherwise returns {@code null}.
     */
    private Drop deadLetter(Envelope envelope, ConsumerRecord<byte[], byte[]> record, String reason, Throwable error,
                            String dropReason, int attempts, int recordedAttempts) throws Exception {
        String dlq = retryTopics == null ? null : retryTopics.dlqTopic();
        if (dlq == null) {
            // dead-lettering disabled → degrade to commit-and-drop, a terminal drop that is never silent (ADR-0044)
            return drop(dropReason, envelope, record, attempts);
        }
        Envelope annotated = DeadLetters.annotate(
            envelope, reason, originalTopic(record), recordedAttempts,
            error == null ? null : safeText(error.getMessage()),
            error == null ? null : error.getClass().getName());
        List<Header> headers = KafkaHeaders.of(annotated);
        headers.add(KafkaHeaders.header(KafkaHeaders.ORIGINAL_TOPIC, originalTopic(record)));
        send(dlq, record.key(), annotated, headers, System.currentTimeMillis());
        notifyDeadLetter(record, envelope, dlq, reason);
        return null;
    }

    /**
     * Forward an undecodable/rejected record's raw bytes to the DLQ (no envelope to annotate) and wait for the broker
     * to acknowledge the write, so the caller can refuse to commit when it failed. No DLQ configured → nothing to
     * confirm (commit-and-drop, as for every DLQ path).
     */
    private Drop deadLetterRawConfirmed(ConsumerRecord<byte[], byte[]> record) throws Exception {
        String dlq = retryTopics == null ? null : retryTopics.dlqTopic();
        if (dlq == null) {
            // a version-gated record with dead-lettering off: committed and dropped, logged (ADR-0044)
            // §6.7: the body is never decoded, not even for the log; the ids come from the contract headers.
            return new Drop("dead_letter_disabled", headerOrEmpty(record, KafkaHeaders.MESSAGE_ID),
                headerOrEmpty(record, KafkaHeaders.TRACE_ID), originalTopic(record), -1);
        }
        requireProducer();
        producer.send(new ProducerRecord<>(dlq, null, System.currentTimeMillis(), record.key(),
            record.value(), record.headers())).get();
        notifyDeadLetter(record, null, dlq, "");
        return null;
    }

    /**
     * Dead-letter an undecodable (poison) body (§6.5, ADR-0035): a body that is a strict JSON object is spliced (its
     * members kept verbatim, no value re-encoded), anything else is carried as {@code raw} (plain text when valid
     * UTF-8, otherwise base64 plus {@code raw_encoding: "base64"}; never U+FFFD substitution), and a
     * {@code dead_letter} block with reason {@code poison} is attached. The record key is carried unchanged and the
     * write is awaited, so the caller never commits past a failed write. No DLQ configured → commit-and-drop, as for
     * every DLQ path.
     */
    private Drop deadLetterPoison(ConsumerRecord<byte[], byte[]> record, Throwable cause)
        throws Exception {
        String dlq = retryTopics == null ? null : retryTopics.dlqTopic();
        if (dlq == null) {
            // dead-lettering disabled → commit-and-drop, logged (ADR-0044)
            return drop("dead_letter_disabled", null, record,
                Math.max(KafkaHeaders.integer(record.headers(), KafkaHeaders.ATTEMPTS, 0), 0));
        }
        requireProducer();
        byte[] body = record.value() == null ? new byte[0] : record.value();
        String json = PoisonRecord.build(body, originalTopic(record),
            Math.max(KafkaHeaders.integer(record.headers(), KafkaHeaders.ATTEMPTS, 0), 0),
            safeText(cause.getMessage()), cause.getClass().getName());
        List<Header> headers;
        try {
            headers = KafkaHeaders.of(EnvelopeCodec.decode(json, warning -> { }));
        } catch (RuntimeException | StackOverflowError undecodableRecord) {
            // A spliced body keeps values the core codec may not carry (1e400, nesting beyond its parser): the
            // record is still written verbatim, only the envelope-derived headers are skipped.
            headers = new ArrayList<>();
        }
        headers.add(KafkaHeaders.header(KafkaHeaders.ORIGINAL_TOPIC, originalTopic(record)));
        producer.send(new ProducerRecord<>(dlq, null, System.currentTimeMillis(), record.key(),
            json.getBytes(StandardCharsets.UTF_8), headers)).get();
        notifyDeadLetter(record, null, dlq, "poison");
        return null;
    }

    /**
     * Send and wait for the broker's acknowledgement; a failure surfaces so the caller never commits past it. The
     * original record {@code key} is carried unchanged (a null key stays null, an empty key stays empty, none is
     * synthesised) so a keyed stream keeps its key across retry tiers and the DLQ.
     */
    private void send(String topic, byte[] key, Envelope envelope, List<Header> headers, long timestamp)
        throws Exception {
        requireProducer();
        byte[] value = EnvelopeCodec.encode(envelope).getBytes(StandardCharsets.UTF_8);
        producer.send(new ProducerRecord<>(topic, null, timestamp, key, value, headers)).get();
    }

    // -- helpers ----------------------------------------------------------------------------

    /**
     * Reports a DLQ write the broker just confirmed (ADR-0039 section 5.1). {@code queue} is {@code meta.queue} when the
     * envelope carries one, else the topic the record was consumed from. Never throws on an observer failure.
     */
    private void notifyDeadLetter(ConsumerRecord<byte[], byte[]> record, Envelope envelope, String dlq, String reason) {
        if (deadLetterObserver == null) {
            return;
        }
        String queue = envelope != null && envelope.meta() != null
            && !EnvelopeCodec.isBlankAscii(envelope.meta().queue()) ? envelope.meta().queue() : originalTopic(record);
        DeadLetterObserver.notifySafely(deadLetterObserver, new DeadLetterEvent(queue, dlq, reason));
    }

    /**
     * {@code text} with every unpaired surrogate replaced by U+FFFD. A handler's exception message goes into the DLQ record
     * and has no say in whether it can be written: the core encoder (1.17+) refuses an unpaired surrogate with a
     * {@link BabelQueueException}, which would escape the settle path (it reads as a misconfiguration there) and leave the
     * record unwritten; older cores wrote {@code ?}. A well-formed message is returned unchanged.
     */
    static String safeText(String text) {
        if (text == null) {
            return null;
        }
        StringBuilder out = null;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            boolean paired = Character.isHighSurrogate(c) && i + 1 < text.length()
                && Character.isLowSurrogate(text.charAt(i + 1));
            if (paired) {
                if (out != null) {
                    out.append(c).append(text.charAt(i + 1));
                }
                i++;
            } else if (Character.isSurrogate(c)) {
                if (out == null) {
                    out = new StringBuilder(text.length()).append(text, 0, i);
                }
                out.append('\uFFFD');
            } else if (out != null) {
                out.append(c);
            }
        }
        return out == null ? text : out.toString();
    }

    /**
     * Builds the {@link Drop} for {@code record}. The ids come from {@code envelope} when it was decoded, otherwise from
     * the body when it is a JSON object carrying them as strings, otherwise they are empty.
     */
    private static Drop drop(String reason, Envelope envelope, ConsumerRecord<byte[], byte[]> record, int attempts) {
        String metaId = "";
        String traceId = "";
        if (envelope != null) {
            metaId = envelope.meta() != null && envelope.meta().id() != null ? envelope.meta().id() : "";
            traceId = envelope.traceId() != null ? envelope.traceId() : "";
        } else {
            String[] ids = bodyIdentifiers(record.value());
            metaId = ids[0];
            traceId = ids[1];
        }
        return new Drop(reason, metaId, traceId, originalTopic(record), attempts);
    }

    private static String headerOrEmpty(ConsumerRecord<byte[], byte[]> record, String name) {
        String value = KafkaHeaders.string(record.headers(), name);
        return value == null ? "" : value;
    }

    /** {@code [meta.id, trace_id]} of a JSON-object body when they are strings, else empty strings. Never throws. */
    private static String[] bodyIdentifiers(byte[] value) {
        String[] none = {"", ""};
        if (value == null || value.length == 0) {
            return none;
        }
        try {
            Envelope parsed = EnvelopeCodec.decode(new String(value, StandardCharsets.UTF_8), warning -> { });
            return new String[] {
                parsed.meta() != null && parsed.meta().id() != null ? parsed.meta().id() : "",
                parsed.traceId() != null ? parsed.traceId() : ""};
        } catch (RuntimeException | StackOverflowError notAnEnvelope) {
            return none;
        }
    }

    /**
     * The terminal-drop warning (ADR-0044 decision 2): exactly one record, as {@code key=value} pairs. A failing sink
     * must never reach the settle path, so it is swallowed (the offset is already committed).
     */
    private void warnTerminalDrop(Drop drop) {
        if (drop == null) {
            return;
        }
        String message = "Terminal drop: reason=" + drop.reason() + " meta_id=" + drop.metaId()
            + " trace_id=" + drop.traceId() + " queue=" + drop.queue()
            + (drop.attempts() >= 0 ? " attempts=" + drop.attempts() : "");
        try {
            warnSink.accept(message);
        } catch (RuntimeException ignored) { // NOPMD - a failing log sink must never reach the settle path
            // the record is already committed; nothing to undo
        }
    }

    private void commit(ConsumerRecord<byte[], byte[]> record) {
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        consumer.commitSync(Map.of(tp, new OffsetAndMetadata(record.offset() + 1)));
    }

    private static String urn(ConsumerRecord<byte[], byte[]> record, Envelope envelope) {
        String header = KafkaHeaders.string(record.headers(), KafkaHeaders.JOB);
        return header != null && !header.isBlank() ? header : EnvelopeCodec.urn(envelope);
    }

    private static String originalTopic(ConsumerRecord<byte[], byte[]> record) {
        String original = KafkaHeaders.string(record.headers(), KafkaHeaders.ORIGINAL_TOPIC);
        return original != null ? original : record.topic();
    }

    /** The raw {@code bq-schema-version} header as UTF-8, or {@code null} when absent (or valueless). */
    private static String schemaVersionHeader(ConsumerRecord<byte[], byte[]> record) {
        Header header = record.headers().lastHeader(KafkaHeaders.SCHEMA_VERSION);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    /**
     * The shared cross-SDK "blank" definition for {@code bq-schema-version}: the empty string, or a value made up
     * <b>only</b> of ASCII whitespace ({@code ' '}, {@code \t}, {@code \n}, U+000B, {@code \f}, {@code \r}). Anything else
     * (NBSP, U+001C–U+001F, U+0085, U+FEFF, …) is <b>not</b> blank, unlike {@link String#isBlank()}.
     */
    private static boolean isBlankSchemaVersion(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c != ' ' && (c < '\t' || c > '\r')) {
                return false;
            }
        }
        return true;
    }

    private static String value(ConsumerRecord<byte[], byte[]> record) {
        return record.value() == null ? "" : new String(record.value(), StandardCharsets.UTF_8);
    }

    private void requireProducer() {
        if (producer == null) {
            throw new BabelQueueException("This Kafka consumer needs a producer to republish (retry/DLQ).");
        }
    }

    /**
     * Invokes {@code onError} where it must not be able to disturb settlement: a throwing callback is swallowed
     * (there is no safer sink than the consumer itself), so the commit / seek-back already performed stands and
     * the poll loop keeps running.
     */
    private void report(Throwable error, Envelope envelope, ConsumerRecord<byte[], byte[]> record) {
        if (onError != null) {
            try {
                onError.onError(error, envelope, record);
            } catch (RuntimeException ignored) {
                // A misbehaving observer must not bypass the commit / seek-back.
            }
        }
    }

    /** Fluent builder for {@link KafkaConsumer}. */
    public static final class Builder {
        private final Consumer<byte[], byte[]> consumer;
        private final Map<String, BabelHandler> handlers = new HashMap<>();
        private Producer<byte[], byte[]> producer;
        private RetryTopics retryTopics;
        private int maxTries = 3;
        private String unknownUrn = UnknownUrnStrategy.FAIL;
        private ErrorHandler onError;
        private Duration pollTimeout = Duration.ofMillis(1000);
        private DeadLetterObserver deadLetterObserver;
        private java.util.function.Consumer<String> warnSink;

        private Builder(Consumer<byte[], byte[]> consumer) {
            this.consumer = Objects.requireNonNull(consumer, "consumer");
        }

        /** Register {@code handler} for {@code urn} (the last registration wins). */
        public Builder handler(String urn, BabelHandler handler) {
            this.handlers.put(urn, handler);
            return this;
        }

        public Builder handlers(Map<String, BabelHandler> handlers) {
            this.handlers.putAll(handlers);
            return this;
        }

        /** The producer used to republish to retry/DLQ topics (required for retry/DLQ). */
        public Builder producer(Producer<byte[], byte[]> producer) {
            this.producer = producer;
            return this;
        }

        /** The retry/DLQ topology; enables per-record retry, delay, and dead-lettering. */
        public Builder retryTopics(RetryTopics retryTopics) {
            this.retryTopics = retryTopics;
            return this;
        }

        /** Attempts before terminal dead-lettering (default 3). */
        public Builder maxTries(int maxTries) {
            this.maxTries = maxTries;
            return this;
        }

        /** Strategy for a URN with no handler: {@link UnknownUrnStrategy} values (default {@code fail}). */
        public Builder unknownUrn(String strategy) {
            this.unknownUrn = strategy;
            return this;
        }

        public Builder onError(ErrorHandler onError) {
            this.onError = onError;
            return this;
        }

        public Builder pollTimeout(Duration pollTimeout) {
            this.pollTimeout = pollTimeout;
            return this;
        }

        /**
         * Optional observer called once per record written to the DLQ topic, after the write is confirmed
         * (ADR-0039 section 5.1). Failures of the observer are logged and never change the settle outcome.
         */
        public Builder deadLetterObserver(DeadLetterObserver deadLetterObserver) {
            this.deadLetterObserver = deadLetterObserver;
            return this;
        }

        /** Test seam: where the terminal-drop warning goes (default {@link System.Logger} at {@code WARNING}). */
        Builder warnSink(java.util.function.Consumer<String> sink) {
            this.warnSink = sink;
            return this;
        }

        public KafkaConsumer build() {
            return new KafkaConsumer(this);
        }
    }
}
