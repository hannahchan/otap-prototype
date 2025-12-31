# OTAP Prototype Server

A minimal Rust server for learning the OpenTelemetry Arrow Protocol (OTAP). This prototype receives OTAP payloads and logs detailed information about their structure to help you understand how the protocol works.

## Table of Contents

- [What is OTAP?](#what-is-otap)
- [Protocol Architecture](#protocol-architecture)
- [Message Structure](#message-structure)
- [Arrow IPC Format](#arrow-ipc-format)
- [Payload Types and Data Model](#payload-types-and-data-model)
- [Schema Management](#schema-management)
- [Running the Server](#running-the-server)
- [Understanding the Output](#understanding-the-output)
- [Testing the Prototype](#testing-the-prototype)

---

## What is OTAP?

**OTAP (OpenTelemetry Arrow Protocol)** is an alternative transport protocol for OpenTelemetry data that uses Apache Arrow's columnar format instead of the traditional row-oriented OTLP (OpenTelemetry Protocol).

### Why Arrow?

Traditional OTLP sends telemetry as rows - each span, log, or metric is a self-contained message with all its fields. This is intuitive but inefficient for compression:

```
OTLP (row-oriented):
┌─────────────────────────────────────────────────────────────┐
│ Span 1: trace_id=abc, name="GET /api", duration=50ms, ...   │
│ Span 2: trace_id=abc, name="db.query", duration=30ms, ...   │
│ Span 3: trace_id=def, name="GET /api", duration=45ms, ...   │
└─────────────────────────────────────────────────────────────┘
```

OTAP reorganizes this data into columns, where similar values are grouped together:

```
OTAP (column-oriented):
┌──────────────────┬─────────────────────┬─────────────────┐
│ trace_id         │ name                │ duration        │
├──────────────────┼─────────────────────┼─────────────────┤
│ abc              │ "GET /api"          │ 50ms            │
│ abc              │ "db.query"          │ 30ms            │
│ def              │ "GET /api"          │ 45ms            │
└──────────────────┴─────────────────────┴─────────────────┘
```

### Benefits

1. **Better Compression**: Similar values in a column compress much better than scattered across rows. OTAP typically achieves 20-40% better compression than OTLP with ZSTD.

2. **Dictionary Encoding**: Repeated strings (like span names, attribute keys) are stored once in a dictionary and referenced by small integer IDs.

3. **Efficient Attribute Handling**: Attributes are normalized into separate tables, avoiding repetition of resource/scope attributes across every span.

---

## Protocol Architecture

OTAP uses **gRPC with bidirectional streaming**. There are three separate services, one for each signal type:

```
┌─────────────────────────────────────────────────────────────────┐
│                        OTAP Server                              │
├─────────────────────┬─────────────────────┬─────────────────────┤
│ ArrowTracesService  │ ArrowLogsService    │ ArrowMetricsService │
│                     │                     │                     │
│ rpc ArrowTraces(    │ rpc ArrowLogs(      │ rpc ArrowMetrics(   │
│   stream Batch      │   stream Batch      │   stream Batch      │
│ ) returns (         │ ) returns (         │ ) returns (         │
│   stream Status     │   stream Status     │   stream Status     │
│ )                   │ )                   │ )                   │
└─────────────────────┴─────────────────────┴─────────────────────┘
```

### Why Bidirectional Streaming?

Unlike request-response protocols, OTAP maintains a long-lived stream:

```
Client (Exporter)                         Server (Receiver)
      │                                         │
      │──── BatchArrowRecords (batch_id=1) ────>│
      │                                         │
      │──── BatchArrowRecords (batch_id=2) ────>│
      │                                         │
      │<──────── BatchStatus (batch_id=1) ──────│
      │                                         │
      │──── BatchArrowRecords (batch_id=3) ────>│
      │                                         │
      │<──────── BatchStatus (batch_id=2) ──────│
      │<──────── BatchStatus (batch_id=3) ──────│
      │                                         │
      ▼                                         ▼
```

This allows:
- **Pipelining**: Send multiple batches without waiting for acknowledgment
- **Backpressure**: Server can slow down acknowledgments to signal the client to slow down
- **Stateful Streams**: Arrow schemas and dictionaries persist across messages

---

## Message Structure

### BatchArrowRecords (Client → Server)

The main message sent from exporters to receivers:

```protobuf
message BatchArrowRecords {
  int64 batch_id = 1;                    // Unique ID for this batch
  repeated ArrowPayload arrow_payloads = 2;  // The actual data
  bytes headers = 3;                     // Optional HPACK-encoded headers
}
```

- **batch_id**: A unique identifier. The server acknowledges each batch by this ID.
- **arrow_payloads**: One or more Arrow IPC payloads (see below).
- **headers**: Optional metadata encoded with HPACK (HTTP/2 header compression).

### ArrowPayload (The Data Container)

Each payload contains Arrow IPC data for one "table" in the data model:

```protobuf
message ArrowPayload {
  string schema_id = 1;      // Identifies the Arrow schema
  ArrowPayloadType type = 2; // What kind of data (SPANS, LOG_ATTRS, etc.)
  bytes record = 3;          // Arrow IPC bytes
}
```

- **schema_id**: A string that identifies the current schema version. When this changes, the consumer must reset its Arrow IPC reader.
- **type**: An enum indicating what data this payload contains.
- **record**: Raw bytes containing one or more Arrow IPC messages.

### BatchStatus (Server → Client)

The server's acknowledgment:

```protobuf
message BatchStatus {
  int64 batch_id = 1;        // Which batch this acknowledges
  StatusCode status_code = 2; // OK, INVALID_ARGUMENT, etc.
  string status_message = 3;  // Human-readable message
}
```

---

## Arrow IPC Format

The `record` field in ArrowPayload contains data in Arrow's **IPC Streaming Format**. This is a sequence of messages:

```
┌─────────────────────────────────────────────────────────────┐
│                    Arrow IPC Stream                         │
├──────────────┬──────────────────┬──────────────┬────────────┤
│    Schema    │ DictionaryBatch  │ RecordBatch  │ RecordBatch│
│   Message    │    Message(s)    │   Message    │   Message  │
└──────────────┴──────────────────┴──────────────┴────────────┘
```

### Message Types

1. **Schema Message**: Defines the columns (name, type, nullability). Sent once at the start of a stream or after a schema change.

2. **DictionaryBatch Message**: Contains dictionary values for dictionary-encoded columns. For example, if span names are dictionary-encoded, this message contains the actual strings.

3. **RecordBatch Message**: Contains the actual data - column values for a batch of rows.

### Encapsulated Format

Each IPC message is wrapped in an "encapsulated" format:

```
┌────────────────┬────────────────┬─────────────────┐
│ Continuation   │ Metadata Size  │ Metadata +      │
│ (4 bytes:      │ (4 bytes)      │ Body            │
│  0xFFFFFFFF)   │                │                 │
└────────────────┴────────────────┴─────────────────┘
```

This allows the receiver to read messages without knowing their size in advance.

---

## Payload Types and Data Model

OTAP uses a **normalized, star-schema data model**. Instead of embedding all attributes within each span/log/metric, related data is split into separate tables linked by IDs.

### Trace Data Model

```
                         ┌─────────────────┐
                         │ RESOURCE_ATTRS  │
                         │ (parent_id,     │
                         │  key, value)    │
                         └────────▲────────┘
                                  │
┌─────────────────────────────────┼─────────────────────────────────┐
│                                 │                                 │
│  ┌──────────────────────────────┴──────────────────────────────┐  │
│  │                          SPANS                              │  │
│  │  id, trace_id, span_id, name, start_time, duration,         │  │
│  │  resource_id, scope_id, status, kind, ...                   │  │
│  └──────────────────────────────┬──────────────────────────────┘  │
│                                 │                                 │
└─────────────────────────────────┼─────────────────────────────────┘
         │              │         │         │              │
         ▼              ▼         ▼         ▼              ▼
   ┌──────────┐  ┌───────────┐  ┌─────┐  ┌──────────┐  ┌──────────┐
   │SPAN_ATTRS│  │SPAN_EVENTS│  │SCOPE│  │SPAN_LINKS│  │SPAN_LINK │
   │          │  │           │  │ATTRS│  │          │  │  _ATTRS  │
   └──────────┘  └────┬──────┘  └─────┘  └────┬─────┘  └──────────┘
                      │                      │
                      ▼                      ▼
               ┌────────────┐         ┌────────────┐
               │SPAN_EVENT  │         │SPAN_LINK   │
               │  _ATTRS    │         │  _ATTRS    │
               └────────────┘         └────────────┘
```

### Payload Types Enum

```
Common:
  RESOURCE_ATTRS (1)  - Resource-level attributes
  SCOPE_ATTRS (2)     - Instrumentation scope attributes

Traces:
  SPANS (40)          - Main span records
  SPAN_ATTRS (41)     - Span attributes
  SPAN_EVENTS (42)    - Span events (logs within spans)
  SPAN_LINKS (43)     - Links to other spans
  SPAN_EVENT_ATTRS (44)
  SPAN_LINK_ATTRS (45)

Logs:
  LOGS (30)           - Main log records
  LOG_ATTRS (31)      - Log attributes

Metrics:
  UNIVARIATE_METRICS (10)
  NUMBER_DATA_POINTS (11)
  HISTOGRAM_DATA_POINTS (13)
  ... and many more for different metric types
```

### Why Normalize?

Consider 1000 spans from the same service. In OTLP, each span repeats:
- Resource attributes (service.name, host.name, etc.)
- Scope attributes (library.name, library.version)

In OTAP:
- Resource attributes appear once, linked by `resource_id`
- Scope attributes appear once, linked by `scope_id`
- Only the unique per-span data is repeated

This dramatically reduces data size for typical telemetry workloads.

---

## Schema Management

### The schema_id Field

Each ArrowPayload has a `schema_id` that identifies its Arrow schema. This is crucial for stateful stream processing:

```
Batch 1: schema_id="abc", type=SPANS, record=[Schema + DictBatch + RecordBatch]
Batch 2: schema_id="abc", type=SPANS, record=[RecordBatch]  // Same schema, no Schema msg
Batch 3: schema_id="abc", type=SPANS, record=[DeltaDict + RecordBatch]  // Dict update
Batch 4: schema_id="def", type=SPANS, record=[Schema + DictBatch + RecordBatch]  // NEW schema!
```

When `schema_id` changes:
1. Close the current Arrow IPC reader
2. Create a new reader for the new schema
3. Reset dictionary state

### Why Schemas Change

1. **New Columns**: A new attribute key appears that requires a schema column
2. **Dictionary Overflow**: Dictionary-encoded columns use integer keys (u8, u16, etc.). When the dictionary grows too large, a new schema with larger key type is needed.
3. **Type Changes**: Rarely, a column's data type might need to change

---

## Running the Server

### Prerequisites

- Rust toolchain (rustup.rs)
- protoc (Protocol Buffers compiler)

### Build and Run

```bash
cd ~/Code/otap-prototype
cargo build
cargo run
```

The server starts on `[::1]:4317` (IPv6 localhost, standard OTLP/OTAP port).

### Environment Variables

Control log verbosity with `RUST_LOG`:

```bash
RUST_LOG=debug cargo run   # More verbose
RUST_LOG=warn cargo run    # Less verbose
```

---

## Understanding the Output

When the server receives data, it logs detailed information:

```
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
[TRACES] Received batch_id=1, payload_count=3
  Total payload size: 4521 bytes (4.42 KB)
  Payload #1: type=SPANS, schema_id=0, size=2048 bytes
  Arrow Schema for SPANS (schema_id=0):
    Fields: 12
      - id : UInt16 (nullable=false)
      - trace_id : FixedSizeBinary(16) (nullable=false)
      - span_id : FixedSizeBinary(8) (nullable=false)
      - parent_span_id : FixedSizeBinary(8) (nullable=true)
      - name : Dictionary(UInt16, Utf8) (nullable=false)
      - start_time_unix_nano : UInt64 (nullable=false)
      - duration : UInt64 (nullable=false)
      ...
    RecordBatch #1: 100 rows, 12 columns
  Total for SPANS: 1 batches, 100 rows
  Payload #2: type=SPAN_ATTRS, schema_id=0, size=1523 bytes
  ...
```

### Key Things to Notice

1. **batch_id**: Each batch has a unique ID for acknowledgment
2. **payload_count**: How many Arrow payloads in this batch
3. **Payload types**: SPANS, SPAN_ATTRS, RESOURCE_ATTRS, etc.
4. **schema_id**: Watch for changes indicating schema evolution
5. **Field types**: Notice dictionary-encoded fields (e.g., `Dictionary(UInt16, Utf8)`)
6. **Row counts**: How many records in each batch

---

## Testing the Prototype

### Option 1: OpenTelemetry Collector with otelarrowexporter

Configure an OpenTelemetry Collector to export via OTAP:

```yaml
exporters:
  otelarrow:
    endpoint: "[::1]:4317"
    tls:
      insecure: true

service:
  pipelines:
    traces:
      exporters: [otelarrow]
```

### Option 2: Using the otel-arrow Test Tools

The otel-arrow repository contains test utilities. Check the `rust/otap-dataflow/benchmarks/` directory for examples of generating test data.

### Option 3: Write a Test Client

Create a simple gRPC client that sends test BatchArrowRecords. The proto definitions are in `proto/opentelemetry/proto/experimental/arrow/v1/arrow_service.proto`.

---

## Further Reading

- [OTel Arrow Protocol Specification](https://github.com/open-telemetry/otel-arrow/blob/main/docs/otap_basics.md)
- [Arrow IPC Format](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc)
- [OpenTelemetry Collector Arrow Components](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/otelarrowexporter)

---

## Code Structure

```
src/main.rs
├── otap module          - Generated protobuf code (from build.rs)
├── payload_type_name()  - Converts enum to readable string
├── decode_arrow_ipc()   - Parses Arrow IPC and logs schema/batches
├── process_batch()      - Logs stats for each BatchArrowRecords
├── handle_stream()      - Generic bidirectional stream handler
├── TracesService        - Implements ArrowTracesService
├── LogsService          - Implements ArrowLogsService
├── MetricsService       - Implements ArrowMetricsService
└── main()               - Server setup and startup
```
