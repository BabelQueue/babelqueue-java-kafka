# Changelog

All notable changes to `com.babelqueue:babelqueue-kafka` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.6.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description and the README introduction use the canonical BabelQueue
  wording, and the README install snippet points at 1.6.1.
- Vendored conformance suite bumped 1.6.0 to 1.13.0 (CI pin included); the runner is unchanged and passes against it.
  Test-only change.

## [1.6.0] - 2026-12-05

Requires `babelqueue-core` 1.17.0 (was 1.15.0), so a body with a lone surrogate escape is poison (ADR-0045).

### Changed

- **A terminal drop with no DLQ topic is no longer silent (ADR-0044).** With no `<topic>.dlq` configured
  (`RetryTopics.withoutDlq()`, or no `retryTopics` at all) the consumer committed and dropped an exhausted handler
  failure, the `dead_letter` unknown-URN strategy, a poison body and a version-gated record without a trace. Each now
  writes exactly one warning through `System.Logger` (logger `com.babelqueue.kafka.KafkaConsumer`, level `WARNING`):
  `Terminal drop: reason=exhausted meta_id=... trace_id=... queue=orders attempts=3`, with `reason` `exhausted`,
  `unknown_urn` or `dead_letter_disabled` (the `dead_letter` strategy, a poison or a version-gated record, which never
  write while the DLQ is off). `meta_id` / `trace_id` are empty when the body is not an envelope, `attempts` is left
  out when unknown, and the warning is written only after the offset commit succeeded. `delete` and a retry below the
  cap do not warn. A failing log handler never reaches the settle path.
- **An unmapped URN under `fail` no longer stalls the partition (ADR-0044).** The consumer threw without committing
  and never gave up: on a real client it neither rewound nor ended, so a restart redelivered the record without end.
  Deliveries are now counted per topic/partition/offset in the process (on top of the `bq-attempts` the record
  carries): below `maxTries` (default 3) the partition is rewound to the record, `onError` receives the
  `UnknownUrnException` and `poll()` throws it, as before, but **only after the rest of the batch was processed**: the
  other partitions' records are handled and committed normally (throwing mid-batch would have skipped them for good,
  since the client's fetch position has already moved past them); the rewound partition's later records are skipped and
  redelivered. At `maxTries` the record goes to `<topic>.dlq` with `reason: "unknown_urn"` (`dead_letter.attempts` is the
  counted value) or, with no DLQ topic, is committed and dropped (above), and the offset is committed. The counter resets
  on restart, so a record with `bq-attempts` already at `maxTries - 1` is settled on its first delivery. `run(...)`
  does not catch the exception; a caller that keeps consuming wraps `poll()` itself. If another exception leaves the
  batch first (a misconfiguration), that one is raised and the unmapped URN is not carried into the next `poll()`.
- **A failing handler without retry tiers is bounded in place instead of raising or dead-lettering at once
  (ADR-0044, owner decision 2026-12-05).** With neither retry tiers nor a DLQ the consumer raised
  `BabelQueueException` ("requires retry topics and/or a DLQ") and committed nothing; with a DLQ but no tiers it wrote the
  first failure to `<topic>.dlq`. Both now retry in place: the partition is rewound and the record redelivered, counted per
  offset in the process (plus the `bq-attempts` it carries), `poll()` does not raise, `onError` still receives every
  failure. At `maxTries` the record goes to `<topic>.dlq` (`reason: "failed"`, `dead_letter.attempts` = counted) or, with no
  DLQ topic, is committed and dropped with the `reason=exhausted` warning. With tiers nothing changes (the
  `bq-attempts` republish is the counter). A delay or `release` without tiers still raises `BabelQueueException`.
- **A version-gated record's drop log no longer decodes the body.** The `meta_id` / `trace_id` of the warning come from
  the `bq-message-id` / `bq-trace-id` headers (empty when absent), so the §6.7 gate stays "never decoded".
- **A handler's exception message cannot stop the DLQ write.** An unpaired surrogate in the message (or in a poison
  cause) is replaced by U+FFFD before the record is built: `babelqueue-core` 1.17+ refuses to encode it with a
  `BabelQueueException`, which the settle path reads as a misconfiguration and lets escape `poll()`.

## [1.5.0] - 2026-12-03

### Changed

- **`kafka-clients` 3.9.2 -> 4.4.0.** The Kafka client is now the 4.x line. The public API of this
  module is unchanged and the envelope is untouched (`schema_version` stays `1`); only the build
  and the tests moved (the `MockProducer` test double lost its 3-argument constructor in 4.0).
  The live-broker CI job now runs `apache/kafka:4.4.0`.
- **Minimum Kafka broker is now 2.1.** `kafka-clients` 4.x speaks only the protocol versions
  that Kafka 2.1 and later brokers support, so the client no longer connects to brokers older
  than 2.1. Run against brokers 2.1 or newer (a 4.x broker is fine).

## [1.4.0] - 2026-11-03

### Added

- **Dead-letter observer (ADR-0039 section 5.1).** `KafkaConsumer.Builder#deadLetterObserver(DeadLetterObserver)` takes the core's optional `com.babelqueue.DeadLetterObserver` (needs a `babelqueue-core` that ships it). It is called once per record the SDK wrote to the DLQ topic, after the broker confirmed the write: an exhausted retry, an unmapped URN under `dead_letter`, a poison body, and a raw record rejected by the schema-version gate (empty `reason`). `DeadLetterEvent.queue` is `meta.queue` when the envelope carries one, else the topic the record came from. It is not called when the write fails, for a retry-tier republish, or when no DLQ is configured; an observer failure is logged and never changes the settle outcome. Without an observer nothing changes.
- **W3C `traceparent` out-of-band propagation (ADR-0028).** `KafkaPublisher`: `publishWithHeaders(Envelope, Map<String,String>)` (the produce-side seam for the core's `com.babelqueue.otel.HeaderSender`) and a `publish(..., Map<String,String> headers)` overload carry out-of-band headers (e.g. `traceparent`, `tracestate`) as UTF-8 Kafka record headers beside the contract `bq-` entries. A contract entry always wins a collision; blank keys/values are skipped; with no/empty headers the message is identical to a plain `publish`. The envelope body is untouched (GR-1, `schema_version` stays 1).
- `BabelHandler.headersOf(ConsumerRecord<byte[], byte[]>)` surfaces the delivered UTF-8 Kafka record headers as a `Map<String,String>` — the `Supplier` source for `Tracing.wrapHandler(tracer, handler, headers)`, so the consumer span becomes a true child of the producer span. No OpenTelemetry dependency is added (the core's OTel API stays optional).

## [1.3.1] - 2026-10-26

### Changed

- The poison `dead_letter` block is now built by core `PoisonRecord.build(body, originalQueue, attempts, error, exception)` (babelqueue-core 1.14.0) instead of by hand; the DLQ record is byte-for-byte unchanged (`reason: "poison"`, `failed_at`, `lang: "java"`). The local `PoisonRecord` copy was removed.

## [1.3.0] - 2026-10-24

### Added

- `KafkaRetryReinjector` (broker-bindings §6.4, ADR-0034 §5–§7): the retry-tier re-inject consumer. It drains every `<topic>.retry.<n>`, waits until `record.timestamp + tier_ms` (clamped to `[now, now + tier_ms]`) by pausing the partition — the poll loop is never blocked — and writes the record back to `bq-original-topic` with the value and key byte-for-byte. No decode/re-encode, `attempts` untouched, undecodable records forwarded as-is; `bq-delay` and `bq-original-topic` are dropped, every other header (`traceparent` included) is kept. The offset is committed only after the broker acknowledged the write.
- `RetryTopics.RECOMMENDED_TIERS` (5 s / 30 s / 5 min / 30 min) and `RetryTopics.Builder.recommendedTiers()` — opt-in; the default stays "no tiers".
- Conformance `kafka_poison` section (92 cases) is run by `KafkaPoisonConformanceTest`; the hand-copied `poison-trigger-set.json` is gone.

### Changed

- Local `PoisonRecord` copy: the `dead_letter` argument is now validated as a single JSON object and rejected otherwise. Kept in sync with `babelqueue-core`.
- Retry republish carries the failed record's non-`bq-*` headers (W3C `traceparent`) onto the retry tier so the trace stays one chain through the re-inject hop.
- A record with no usable identity (no `job`/`urn` in the body and no `bq-job` header) is dead-lettered as poison; a non-string `job` is no longer a shape violation of its own (the identity check decides, per the conformance `kafka_poison` section).
- **Poison DLQ record shape follows ADR-0035:** a strict JSON object body is spliced byte for byte with a `dead_letter` member (no value is re-encoded, so `1e400`, big integers and repeated member names survive); anything else is wrapped as `{"raw": ..., "raw_encoding"?: "base64", "dead_letter": ...}`. A body that is not valid UTF-8 is carried as standard base64 plus `raw_encoding: "base64"` instead of with U+FFFD substitution, and an object that already has a top-level `dead_letter` is wrapped. The new `poison_dlq` conformance section is run by `PoisonDlqConformanceTest`.
- Vendored conformance bumped to v1.6.0; CI pins `BQ_CONFORMANCE_VERSION=1.6.0` and verifies `fetch.sh` against `BQ_FETCH_SH_SHA256`.

## [1.2.1] - 2026-10-17

### Fixed

- Unknown top-level keys and unknown `meta` keys (ADR-0031 extension keys, e.g. `extra_top`, `meta.vendor_flag`) are no longer lost when a message is republished to a retry topic: the attempt bump now uses `Envelope.withAttempts`, which carries the extras, instead of rebuilding the envelope through the 6-argument constructor. The dead-letter copy already preserved them; regression tests now lock both paths.
- `KafkaRedriveTransport` no longer treats a job made only of Unicode whitespace (e.g. U+2003) as blank when deciding whether to project the `bq-*` headers: blank is the closed ASCII set (space, tab, LF, VT, FF, CR) of ADR-0031 (c), so it matches the other SDKs. The check is local to the transport, so it does not depend on the resolved core version.

### Changed

- Docs only: the note in the previous release that the Go reference's case-insensitive envelope-key read "is tightened separately" is now closed — Go core 1.14.0 reads envelope keys exactly (case-sensitive, last duplicate wins), so every SDK now decides poison on the same exact-case keys.
- The `babelqueue-core` dependency is raised to 1.11.0, so the ADR-0031 decode behaviour (`job` + `urn` warning, closed ASCII blank set) and encode-time extension-key rejection come in transitively.

## [1.2.0] - 2026-10-12

### Changed

- An undecodable (poison) body is now dead-lettered the way the Go reference does (§6.5) instead of as an
  annotated empty envelope that lost the original body: a body that is a single JSON object keeps its keys, anything
  else (non-JSON, a JSON scalar/array, trailing tokens, an empty value; invalid UTF-8 is stored with U+FFFD
  substitutions) is wrapped as `{"raw": "<body>"}`, and a `dead_letter` block with `reason: "poison"` is attached
  (`error` / `exception` from the decode failure, `original_queue` = the consumed topic, `attempts` from the
  `bq-attempts` header, `lang: "java"`). **Behaviour change - the poison trigger set is now exactly Go's:** a record is poison when, and only when, the Go reference's typed `babelqueue.Decode` would reject it - `data` / `meta` / `dead_letter` not an object; `job`, `trace_id`, `meta.id|queue|lang` or `dead_letter.reason|error|exception|original_queue|lang` not a string; `meta.schema_version`, `meta.created_at`, `attempts` or `dead_letter.failed_at|attempts` not an integer that fits int64 (so a string such as `"2026"`, a fraction, an exponent such as `1e2`, or an out-of-range value is poison); a number in `data` that is not a finite double (`1e400`); duplicate keys are each type-checked and member names are matched exactly as spelled (case-sensitive, as the contract schema and the core decoder read them; `JOB` or `Meta` is an unknown member); and a malformed body (leading zeros, `NaN`, trailing tokens, a BOM, a second object). A JSON `null` body is not poison (empty envelope, unknown-URN path); a non-string `urn` alias is ignored. Previously only a top-level subset was checked.
 A well-typed but non-conformant envelope (missing `data`, blank `trace_id`, a body `schema_version` other than 1) is **no longer dead-lettered** by `EnvelopeCodec.accepts`: like Go, which never calls `Accepts` on consume, it is routed by its URN to the handler (an empty URN takes the unknown-URN path).
  The record key is carried unchanged and the offset is
  committed only after the DLQ write is confirmed (otherwise the partition is rewound, as before). The §6.7
  schema-version-gate rejection still forwards the record raw.
- Poison DLQ records: a body holding a number the codec cannot write back (e.g. `1e400`) is carried verbatim as `{"raw": ...}` instead of failing the DLQ write, and `KafkaHeaders.of` no longer projects `bq-schema-version: 0` when the body has no `meta.schema_version` (a later §6.7 gate would have rejected the DLQ record). Remaining, intentional differences from the Go reference for a poison record: `dead_letter.attempts` is the `bq-attempts` header (Go writes 0) and `original_queue` is the `bq-original-topic` header when present (Go writes the consumed topic); the DLQ record also carries `bq-original-topic` plus the `bq-*` headers projected from the body (Go adds no headers); and a float literal such as `1.0` / `1e2` is re-formatted where the body is re-encoded. The wire envelope and the `dead_letter` shape are unchanged.
- **Any decode failure is poison; the partition is never left to wedge.** The "exactly Go's" trigger set above is corrected in two respects. (1) Any `RuntimeException` **or `StackOverflowError`** from the shape scan, the codec decode or the poison wrapper is dead-lettered as poison (a deeply nested `data` previously overflowed the recursive scanner, escaped `poll`, left the offset uncommitted and locked the partition). The nesting the recursive scanner/parser carries is bounded by the thread's stack (measured at roughly 3000-5000 levels, depending on the thread's stack size), where Go allows 10000; deeper bodies are poison. (2) Member names are matched case-sensitively, exactly as the core decoder reads them (no `encoding/json`-style folding, no `equalsIgnoreCase`); the Go reference's case-insensitive read contradicts the contract schema and is tightened separately. The wire envelope and the `dead_letter` shape are unchanged.

### Fixed

- `KafkaRedriveTransport` now implements `Redrive.Rewinder`: whenever `Redrive.redrive` stops on a failed
  message (a failed restore write back to the DLQ, a failed redrive write, a throwing `select`, a failed
  ack), the consumer is `seek`-ed back to the first unacknowledged record of every partition it has handed
  out in the batch (`Redrive.redrive` pops the whole batch before processing it), so a later cumulative
  commit can no longer skip any of them. A failing `seek` does not stop the others (every partition is
  attempted) and is reported together with the original error. An acknowledged record is never rewound:
  after a failed redrive write whose restore succeeded, only the rest of the batch is (the next record in
  the same partition resumes right after it). Requires a `babelqueue-core` that provides
  `Redrive.Rewinder`.

## [1.1.0] - 2026-10-11

### Added

- `KafkaRedriveTransport`: a `Redrive.Transport` over Apache Kafka (a subscribed DLQ `Consumer` + a `Producer`) so
  `Redrive.redrive` (ADR-0026) can replay `<topic>.dlq` back to the work topic, committing the DLQ offset only after
  the re-publish is acknowledged. It implements the core's `Redrive.KeyedRepublisher`, so the redrive write and the
  restore write back to the DLQ carry the DLQ record's key byte-for-byte (null stays null, empty stays empty, none is
  synthesised; contract §6.5). The `bq-` headers are re-projected from the body being published. The replay-bypass
  header is not propagated by this transport. A restore write (dry run, unselected, undecodable, failed redrive
  write) re-writes the DLQ record verbatim: its original value bytes (a null value stays null; a value that is not
  valid UTF-8 is never altered), headers and key, with a fresh timestamp. **Requires `babelqueue-core` 1.9.0**, which ships
  `Redrive.KeyedRepublisher`; `babelqueue-core.version` is pinned to it.

### Fixed

- `KafkaConsumer` no longer lets a throwing `onError` callback bypass settlement. Previously `onError` ran
  *before* the raw DLQ write + commit on the undecodable-body and non-conformant-envelope paths, and before the
  retry republish / DLQ write + commit on the handler-failure path, so a throwing callback skipped the settlement and
  the record was redelivered forever. These paths now settle first and report afterwards (also when settling fails),
  and `report()` swallows callback exceptions, so the commit / seek-back already performed stands and the poll loop
  keeps running. Behaviour note: a throwing `onError` on the schema-version-gate and rewind paths is now swallowed
  instead of propagating out of `poll()`. No public API change; the envelope, the `dead_letter` block and the
  headers are unchanged (`schema_version` stays 1). Patch-level behaviour fix.

## [1.0.4] - 2026-10-11

### Fixed

- The original Kafka record key is now preserved when the consumer republishes a record: the retry-tier write, the
  unknown-URN release, and the envelope DLQ write all carried a
  `null` key before. A null key stays null, an empty key stays empty and no key is synthesised; the raw/poison DLQ
  already kept it. Partition equality is not guaranteed. The envelope, the `dead_letter` block and the headers are
  unchanged (`schema_version` stays 1). Patch-level behaviour fix.

## [1.0.3] - 2026-10-11

### Fixed

- `KafkaConsumer` no longer loses a record when a retry-tier / DLQ write fails on the non-gate paths
  (handler failure -> retry tier or max-tries `<topic>.dlq`, undecodable body, non-conformant envelope,
  unmapped URN under `dead_letter` / `release`). The write was fire-and-forget and the offset was committed
  regardless; it is now awaited and the offset is committed only after the broker confirmed it. On failure
  nothing is committed, the partition is rewound (`seek`) to the failed record, the rest of that partition's
  batch is skipped and the failure is reported via `onError` - the same protection the §6.7 gate already had.

## [1.0.2] - 2026-10-10

### Fixed

- `KafkaConsumer` now applies the §6.7 schema-version gate **before** decoding the body: when the
  `bq-schema-version` header is present and is not the supported version (`1`), the record is never
  decoded and the handler is never called; it is reported via `onError` (with a `null` envelope), its raw
  bytes are forwarded to `<topic>.dlq` (when configured) and the offset is committed so the partition
  advances. A missing or blank header (empty or ASCII-whitespace-only) keeps the existing decode path.
  Cross-SDK parity (GR-5): the header is read as UTF-8 and compared exactly, with no trimming.
  The gate waits for the DLQ write to be confirmed before committing; if it fails, nothing is committed,
  the partition is rewound (`seek`) to the rejected record, the rest of that partition's batch is skipped and
  the failure goes to `onError`, so the record is redelivered and rejected again instead of being lost.
- Build: removed a duplicate `org.json:json` test dependency from `pom.xml` that made Maven reject the POM.

## [1.0.1] - 2026-10-03

### Security
- Bump `org.apache.kafka:kafka-clients` from 3.9.1 to 3.9.2 (security fix).

## [1.0.0] - 2026-06-13

### Added
- Initial release. An Apache Kafka transport on `babelqueue-core` +
  `org.apache.kafka:kafka-clients`, implementing §6 of the broker-bindings contract. Kafka
  has no native ack/delay/DLQ/delivery-counter, so the binding absorbs all four:
  `KafkaPublisher` (value = canonical envelope, record timestamp = `meta.created_at`, the
  `bq-` header projection — `bq-job` routes; a delay routes to a `<topic>.retry.<n>` tier or
  raises without one) and `KafkaConsumer` (**process-then-commit** manual-commit consume; a
  throwing handler republishes to the next retry tier with **`bq-attempts + 1`** then commits;
  terminal failures go to `<topic>.dlq` with the additive `dead_letter` block; the
  `bq-attempts` header is the authoritative counter with the body as fallback; `fail`/`delete`/
  `release`/`dead_letter` unknown-URN strategies; poison bodies forwarded to the DLQ).
  `RetryTopics` configures the tiered retry/delay topology. Java 17, JUnit 5, JaCoCo ≥90% line
  coverage; the Kafka `Consumer` is mocked with Mockito and the producer with the official
  `MockProducer` (no Kafka, no network). The envelope is unchanged (`schema_version: 1`);
  Apache Kafka is purely additive.
