# Adding OTLP Support to the Prototype

This document describes the changes needed to extend the OTAP prototype server to also accept OTLP (OpenTelemetry Protocol) data. This is useful for:

1. Comparing OTLP and OTAP side-by-side
2. Understanding the structural differences between the protocols
3. Building a receiver that can accept both formats

---

## Table of Contents

- [OTLP vs OTAP Overview](#otlp-vs-otap-overview)
- [Proto Files Needed](#proto-files-needed)
- [OTLP Service Definitions](#otlp-service-definitions)
- [Message Structures](#message-structures)
- [Implementation Changes](#implementation-changes)
- [Key Differences to Notice](#key-differences-to-notice)

---

## OTLP vs OTAP Overview

| Aspect | OTLP | OTAP |
|--------|------|------|
| Data format | Protobuf (row-oriented) | Arrow IPC (column-oriented) |
| RPC style | Unary (request-response) | Bidirectional streaming |
| Statefulness | Stateless | Stateful (schema, dictionaries) |
| Attribute handling | Embedded in each span/log/metric | Normalized into separate tables |
| Compression | Applied to protobuf bytes | Inherent in columnar layout + compression |

### Protocol Flow Comparison

```
OTLP (Unary RPC):
┌────────────────────────────────────────────────────────────────┐
│ Client                                              Server     │
│   │                                                    │       │
│   │── ExportTraceServiceRequest ─────────────────────->│       │
│   │<─ ExportTraceServiceResponse ────────────────────-─│       │
│   │                                                    │       │
│   │── ExportTraceServiceRequest ────────────────────-─>│       │
│   │<─ ExportTraceServiceResponse ────────────────────-─│       │
└────────────────────────────────────────────────────────────────┘

OTAP (Bidirectional Streaming):
┌────────────────────────────────────────────────────────────────┐
│ Client                                              Server     │
│   │                                                    │       │
│   │══════════════ Long-lived stream ═══════════════════│       │
│   │── BatchArrowRecords ──────────────────────────────>│       │
│   │── BatchArrowRecords ──────────────────────────────>│       │
│   │<───────────────────────────────── BatchStatus ─────│       │
│   │── BatchArrowRecords ──────────────────────────────>│       │
│   │<───────────────────────────────── BatchStatus ─────│       │
│   │<───────────────────────────────── BatchStatus ─────│       │
└────────────────────────────────────────────────────────────────┘
```

---

## Proto Files Needed

OTLP requires several proto files from the OpenTelemetry specification. You'll need to add these to the `proto/` directory:

```
proto/
└── opentelemetry/
    └── proto/
        ├── common/v1/
        │   └── common.proto           # KeyValue, AnyValue, etc.
        ├── resource/v1/
        │   └── resource.proto         # Resource definition
        ├── trace/v1/
        │   └── trace.proto            # Span, ScopeSpans, etc.
        ├── logs/v1/
        │   └── logs.proto             # LogRecord, ScopeLogs, etc.
        ├── metrics/v1/
        │   └── metrics.proto          # Metric, NumberDataPoint, etc.
        └── collector/
            ├── trace/v1/
            │   └── trace_service.proto    # TraceService RPC
            ├── logs/v1/
            │   └── logs_service.proto     # LogsService RPC
            └── metrics/v1/
                └── metrics_service.proto  # MetricsService RPC
```

These can be obtained from:
https://github.com/open-telemetry/opentelemetry-proto

---

## OTLP Service Definitions

OTLP defines three services, similar to OTAP, but using **unary RPCs** instead of streaming:

### TraceService

```protobuf
service TraceService {
  rpc Export(ExportTraceServiceRequest) returns (ExportTraceServiceResponse) {}
}
```

### LogsService

```protobuf
service LogsService {
  rpc Export(ExportLogsServiceRequest) returns (ExportLogsServiceResponse) {}
}
```

### MetricsService

```protobuf
service MetricsService {
  rpc Export(ExportMetricsServiceRequest) returns (ExportMetricsServiceResponse) {}
}
```

---

## Message Structures

### Trace Messages (Nested Structure)

OTLP uses a deeply nested structure:

```
ExportTraceServiceRequest
└── resource_spans: [ResourceSpans]
    ├── resource: Resource
    │   └── attributes: [KeyValue]
    └── scope_spans: [ScopeSpans]
        ├── scope: InstrumentationScope
        │   ├── name: string
        │   ├── version: string
        │   └── attributes: [KeyValue]
        └── spans: [Span]
            ├── trace_id: bytes (16)
            ├── span_id: bytes (8)
            ├── parent_span_id: bytes (8)
            ├── name: string
            ├── kind: SpanKind
            ├── start_time_unix_nano: uint64
            ├── end_time_unix_nano: uint64
            ├── attributes: [KeyValue]
            ├── events: [Event]
            │   ├── time_unix_nano: uint64
            │   ├── name: string
            │   └── attributes: [KeyValue]
            ├── links: [Link]
            │   ├── trace_id: bytes
            │   ├── span_id: bytes
            │   └── attributes: [KeyValue]
            └── status: Status
```

### KeyValue (The Universal Attribute Type)

```protobuf
message KeyValue {
  string key = 1;
  AnyValue value = 2;
}

message AnyValue {
  oneof value {
    string string_value = 1;
    bool bool_value = 2;
    int64 int_value = 3;
    double double_value = 4;
    ArrayValue array_value = 5;
    KeyValueList kvlist_value = 6;
    bytes bytes_value = 7;
  }
}
```

### Response Messages

```protobuf
message ExportTraceServiceResponse {
  PartialSuccess partial_success = 1;
}

message PartialSuccess {
  int64 rejected_spans = 1;
  string error_message = 2;
}
```

---

## Implementation Changes

### 1. Update build.rs

Add the new proto files to the build configuration:

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_protos(
            &[
                // Existing OTAP
                "proto/opentelemetry/proto/experimental/arrow/v1/arrow_service.proto",
                // New OTLP
                "proto/opentelemetry/proto/collector/trace/v1/trace_service.proto",
                "proto/opentelemetry/proto/collector/logs/v1/logs_service.proto",
                "proto/opentelemetry/proto/collector/metrics/v1/metrics_service.proto",
            ],
            &["proto"],
        )?;
    Ok(())
}
```

### 2. Add OTLP Module

In `main.rs`, add another module for the generated OTLP code:

```rust
// Existing OTAP
pub mod otap {
    tonic::include_proto!("opentelemetry.proto.experimental.arrow.v1");
}

// New OTLP
pub mod otlp {
    pub mod common {
        tonic::include_proto!("opentelemetry.proto.common.v1");
    }
    pub mod resource {
        tonic::include_proto!("opentelemetry.proto.resource.v1");
    }
    pub mod trace {
        tonic::include_proto!("opentelemetry.proto.trace.v1");
        pub mod collector {
            tonic::include_proto!("opentelemetry.proto.collector.trace.v1");
        }
    }
    pub mod logs {
        tonic::include_proto!("opentelemetry.proto.logs.v1");
        pub mod collector {
            tonic::include_proto!("opentelemetry.proto.collector.logs.v1");
        }
    }
    pub mod metrics {
        tonic::include_proto!("opentelemetry.proto.metrics.v1");
        pub mod collector {
            tonic::include_proto!("opentelemetry.proto.collector.metrics.v1");
        }
    }
}
```

### 3. Implement OTLP Services

Unlike OTAP's streaming handlers, OTLP uses simple unary RPCs:

```rust
use otlp::trace::collector::{
    trace_service_server::{TraceService, TraceServiceServer},
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};

#[derive(Debug, Default)]
pub struct OtlpTraceService;

#[tonic::async_trait]
impl TraceService for OtlpTraceService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let req = request.into_inner();

        // Log statistics
        process_otlp_traces(&req);

        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}
```

### 4. Add Stats Logging for OTLP

Create functions to walk the nested OTLP structure:

```rust
fn process_otlp_traces(req: &ExportTraceServiceRequest) {
    info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    info!("[OTLP TRACES] Received request");

    let mut total_spans = 0;
    let mut total_events = 0;
    let mut total_links = 0;

    for resource_spans in &req.resource_spans {
        // Log resource attributes
        if let Some(resource) = &resource_spans.resource {
            info!("  Resource: {} attributes", resource.attributes.len());
            for attr in &resource.attributes {
                info!("    {}: {:?}", attr.key, attr.value);
            }
        }

        for scope_spans in &resource_spans.scope_spans {
            // Log scope info
            if let Some(scope) = &scope_spans.scope {
                info!("  Scope: {} v{}", scope.name, scope.version);
            }

            // Count and log spans
            for span in &scope_spans.spans {
                total_spans += 1;
                total_events += span.events.len();
                total_links += span.links.len();

                info!(
                    "    Span: name={}, duration={}ns, attrs={}, events={}, links={}",
                    span.name,
                    span.end_time_unix_nano - span.start_time_unix_nano,
                    span.attributes.len(),
                    span.events.len(),
                    span.links.len()
                );
            }
        }
    }

    info!(
        "  Totals: {} spans, {} events, {} links",
        total_spans, total_events, total_links
    );
}
```

### 5. Register Services in main()

Add the OTLP services alongside OTAP:

```rust
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ... logging setup ...

    let addr = "[::1]:4317".parse()?;

    info!("Server starting on {}", addr);
    info!("OTAP Services:");
    info!("  - ArrowTracesService");
    info!("  - ArrowLogsService");
    info!("  - ArrowMetricsService");
    info!("OTLP Services:");
    info!("  - TraceService");
    info!("  - LogsService");
    info!("  - MetricsService");

    tonic::transport::Server::builder()
        // OTAP services
        .add_service(ArrowTracesServiceServer::new(TracesService))
        .add_service(ArrowLogsServiceServer::new(LogsService))
        .add_service(ArrowMetricsServiceServer::new(MetricsService))
        // OTLP services
        .add_service(TraceServiceServer::new(OtlpTraceService))
        .add_service(LogsServiceServer::new(OtlpLogsService))
        .add_service(MetricsServiceServer::new(OtlpMetricsService))
        .serve(addr)
        .await?;

    Ok(())
}
```

---

## Key Differences to Notice

### 1. No Arrow Decoding Needed

OTLP data is already decoded by protobuf. You directly access fields:

```rust
// OTLP - direct field access
let span_name = &span.name;
let duration = span.end_time_unix_nano - span.start_time_unix_nano;

// OTAP - must decode Arrow IPC first
let reader = StreamReader::try_new(cursor, None)?;
for batch in reader {
    let name_col = batch.column_by_name("name")?;
    // ... cast to StringArray, iterate ...
}
```

### 2. Nested vs Normalized Structure

```
OTLP: ResourceSpans → ScopeSpans → Spans (nested, repeated data)
OTAP: SPANS table + RESOURCE_ATTRS table + SCOPE_ATTRS table (normalized, linked by ID)
```

### 3. Stateless vs Stateful

```rust
// OTLP - each request is independent
async fn export(&self, request: Request<ExportTraceServiceRequest>) -> ... {
    // No state to maintain between requests
}

// OTAP - must track schema state per stream
async fn arrow_traces(&self, request: Request<Streaming<BatchArrowRecords>>) -> ... {
    // Must remember schema_id, dictionaries across messages
}
```

### 4. Message Size Comparison

For the same data, you'll notice:
- OTLP messages are larger (repeated resource/scope per batch)
- OTAP messages are smaller (normalized + columnar compression)

Add logging to compare:

```rust
// OTLP
info!("OTLP request size: {} bytes", req.encoded_len());

// OTAP
info!("OTAP batch size: {} bytes", batch.arrow_payloads.iter().map(|p| p.record.len()).sum::<usize>());
```

### 5. Attribute Handling

```rust
// OTLP - attributes are KeyValue pairs with AnyValue
for attr in &span.attributes {
    match &attr.value {
        Some(AnyValue { value: Some(Value::StringValue(s)) }) => { ... }
        Some(AnyValue { value: Some(Value::IntValue(i)) }) => { ... }
        // ... many cases ...
    }
}

// OTAP - attributes are in a separate Arrow table with typed columns
// The SPAN_ATTRS payload has columns: parent_id, key, str_value, int_value, etc.
```

---

## Testing Both Protocols

Once implemented, you can test both with the OpenTelemetry Collector:

```yaml
exporters:
  # OTLP exporter (standard)
  otlp:
    endpoint: "[::1]:4317"
    tls:
      insecure: true

  # OTAP exporter
  otelarrow:
    endpoint: "[::1]:4317"
    tls:
      insecure: true

service:
  pipelines:
    traces/otlp:
      exporters: [otlp]
    traces/otap:
      exporters: [otelarrow]
```

This allows you to send the same telemetry data via both protocols and compare the logged output.

---

## Summary of Required Changes

| Component | Change |
|-----------|--------|
| `proto/` | Add 8+ OTLP proto files |
| `build.rs` | Compile additional protos |
| `Cargo.toml` | No changes needed (same dependencies) |
| `src/main.rs` | Add ~150 lines: module imports, 3 service impls, stats logging |

The OTLP implementation is simpler than OTAP because:
1. No Arrow IPC decoding
2. No schema state management
3. Unary RPCs instead of bidirectional streams
4. Protobuf does all the parsing
