use std::io::Cursor;
use std::pin::Pin;

use arrow::ipc::reader::StreamReader;
use tokio::sync::mpsc;
use tokio_stream::{wrappers::ReceiverStream, Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{info, warn};

// Generated protobuf code
pub mod otap {
    tonic::include_proto!("opentelemetry.proto.experimental.arrow.v1");
}

use otap::{
    arrow_logs_service_server::{ArrowLogsService, ArrowLogsServiceServer},
    arrow_metrics_service_server::{ArrowMetricsService, ArrowMetricsServiceServer},
    arrow_traces_service_server::{ArrowTracesService, ArrowTracesServiceServer},
    ArrowPayloadType, BatchArrowRecords, BatchStatus, StatusCode,
};

/// Convert ArrowPayloadType enum to a human-readable string
fn payload_type_name(t: i32) -> &'static str {
    match ArrowPayloadType::try_from(t) {
        Ok(ArrowPayloadType::Unknown) => "UNKNOWN",
        Ok(ArrowPayloadType::ResourceAttrs) => "RESOURCE_ATTRS",
        Ok(ArrowPayloadType::ScopeAttrs) => "SCOPE_ATTRS",
        Ok(ArrowPayloadType::UnivariateMetrics) => "UNIVARIATE_METRICS",
        Ok(ArrowPayloadType::NumberDataPoints) => "NUMBER_DATA_POINTS",
        Ok(ArrowPayloadType::SummaryDataPoints) => "SUMMARY_DATA_POINTS",
        Ok(ArrowPayloadType::HistogramDataPoints) => "HISTOGRAM_DATA_POINTS",
        Ok(ArrowPayloadType::ExpHistogramDataPoints) => "EXP_HISTOGRAM_DATA_POINTS",
        Ok(ArrowPayloadType::NumberDpAttrs) => "NUMBER_DP_ATTRS",
        Ok(ArrowPayloadType::SummaryDpAttrs) => "SUMMARY_DP_ATTRS",
        Ok(ArrowPayloadType::HistogramDpAttrs) => "HISTOGRAM_DP_ATTRS",
        Ok(ArrowPayloadType::ExpHistogramDpAttrs) => "EXP_HISTOGRAM_DP_ATTRS",
        Ok(ArrowPayloadType::NumberDpExemplars) => "NUMBER_DP_EXEMPLARS",
        Ok(ArrowPayloadType::HistogramDpExemplars) => "HISTOGRAM_DP_EXEMPLARS",
        Ok(ArrowPayloadType::ExpHistogramDpExemplars) => "EXP_HISTOGRAM_DP_EXEMPLARS",
        Ok(ArrowPayloadType::NumberDpExemplarAttrs) => "NUMBER_DP_EXEMPLAR_ATTRS",
        Ok(ArrowPayloadType::HistogramDpExemplarAttrs) => "HISTOGRAM_DP_EXEMPLAR_ATTRS",
        Ok(ArrowPayloadType::ExpHistogramDpExemplarAttrs) => "EXP_HISTOGRAM_DP_EXEMPLAR_ATTRS",
        Ok(ArrowPayloadType::MultivariateMetrics) => "MULTIVARIATE_METRICS",
        Ok(ArrowPayloadType::MetricAttrs) => "METRIC_ATTRS",
        Ok(ArrowPayloadType::Logs) => "LOGS",
        Ok(ArrowPayloadType::LogAttrs) => "LOG_ATTRS",
        Ok(ArrowPayloadType::Spans) => "SPANS",
        Ok(ArrowPayloadType::SpanAttrs) => "SPAN_ATTRS",
        Ok(ArrowPayloadType::SpanEvents) => "SPAN_EVENTS",
        Ok(ArrowPayloadType::SpanLinks) => "SPAN_LINKS",
        Ok(ArrowPayloadType::SpanEventAttrs) => "SPAN_EVENT_ATTRS",
        Ok(ArrowPayloadType::SpanLinkAttrs) => "SPAN_LINK_ATTRS",
        Err(_) => "UNKNOWN",
    }
}

/// Decode Arrow IPC data and log schema/record information
fn decode_arrow_ipc(payload_type: &str, schema_id: &str, data: &[u8]) {
    if data.is_empty() {
        warn!("  Empty Arrow IPC data for {}", payload_type);
        return;
    }

    let cursor = Cursor::new(data);
    match StreamReader::try_new(cursor, None) {
        Ok(reader) => {
            let schema = reader.schema();
            info!(
                "  Arrow Schema for {} (schema_id={}):",
                payload_type, schema_id
            );
            info!("    Fields: {}", schema.fields().len());
            for field in schema.fields() {
                info!(
                    "      - {} : {:?} (nullable={})",
                    field.name(),
                    field.data_type(),
                    field.is_nullable()
                );
            }

            let mut total_rows = 0;
            let mut batch_count = 0;
            for batch_result in reader {
                match batch_result {
                    Ok(batch) => {
                        batch_count += 1;
                        total_rows += batch.num_rows();
                        info!(
                            "    RecordBatch #{}: {} rows, {} columns",
                            batch_count,
                            batch.num_rows(),
                            batch.num_columns()
                        );
                    }
                    Err(e) => {
                        warn!("    Error reading batch: {}", e);
                    }
                }
            }
            info!(
                "  Total for {}: {} batches, {} rows",
                payload_type, batch_count, total_rows
            );
        }
        Err(e) => {
            // Arrow IPC in OTAP may be partial/incremental - this is expected
            warn!(
                "  Could not decode Arrow IPC for {} ({}): {}",
                payload_type, schema_id, e
            );
            info!("    Raw data size: {} bytes", data.len());
        }
    }
}

/// Process a batch of Arrow records and log statistics
fn process_batch(signal: &str, batch: &BatchArrowRecords) {
    info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    info!(
        "[{}] Received batch_id={}, payload_count={}",
        signal,
        batch.batch_id,
        batch.arrow_payloads.len()
    );

    let total_bytes: usize = batch.arrow_payloads.iter().map(|p| p.record.len()).sum();
    info!(
        "  Total payload size: {} bytes ({:.2} KB)",
        total_bytes,
        total_bytes as f64 / 1024.0
    );

    if !batch.headers.is_empty() {
        info!("  Headers size: {} bytes", batch.headers.len());
    }

    for (i, payload) in batch.arrow_payloads.iter().enumerate() {
        let type_name = payload_type_name(payload.r#type);
        info!(
            "  Payload #{}: type={}, schema_id={}, size={} bytes",
            i + 1,
            type_name,
            payload.schema_id,
            payload.record.len()
        );
        decode_arrow_ipc(type_name, &payload.schema_id, &payload.record);
    }
}

/// Generic handler for bidirectional streaming
async fn handle_stream(
    signal: &'static str,
    mut input: Streaming<BatchArrowRecords>,
    tx: mpsc::Sender<Result<BatchStatus, Status>>,
) {
    info!("[{}] Stream started", signal);

    while let Some(result) = input.next().await {
        match result {
            Ok(batch) => {
                let batch_id = batch.batch_id;
                process_batch(signal, &batch);

                let status = BatchStatus {
                    batch_id,
                    status_code: StatusCode::Ok as i32,
                    status_message: "Received".to_string(),
                };
                if tx.send(Ok(status)).await.is_err() {
                    warn!("[{}] Client disconnected", signal);
                    break;
                }
            }
            Err(e) => {
                warn!("[{}] Stream error: {}", signal, e);
                break;
            }
        }
    }

    info!("[{}] Stream ended", signal);
}

type ResponseStream = Pin<Box<dyn Stream<Item = Result<BatchStatus, Status>> + Send>>;

// ============================================================================
// Traces Service
// ============================================================================
#[derive(Debug, Default)]
pub struct TracesService;

#[tonic::async_trait]
impl ArrowTracesService for TracesService {
    type ArrowTracesStream = ResponseStream;

    async fn arrow_traces(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowTracesStream>, Status> {
        let input = request.into_inner();
        let (tx, rx) = mpsc::channel(32);

        tokio::spawn(async move {
            handle_stream("TRACES", input, tx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

// ============================================================================
// Logs Service
// ============================================================================
#[derive(Debug, Default)]
pub struct LogsService;

#[tonic::async_trait]
impl ArrowLogsService for LogsService {
    type ArrowLogsStream = ResponseStream;

    async fn arrow_logs(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowLogsStream>, Status> {
        let input = request.into_inner();
        let (tx, rx) = mpsc::channel(32);

        tokio::spawn(async move {
            handle_stream("LOGS", input, tx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

// ============================================================================
// Metrics Service
// ============================================================================
#[derive(Debug, Default)]
pub struct MetricsService;

#[tonic::async_trait]
impl ArrowMetricsService for MetricsService {
    type ArrowMetricsStream = ResponseStream;

    async fn arrow_metrics(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
        let input = request.into_inner();
        let (tx, rx) = mpsc::channel(32);

        tokio::spawn(async move {
            handle_stream("METRICS", input, tx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

// ============================================================================
// Main
// ============================================================================
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into()),
        )
        .init();

    let addr = "[::1]:4317".parse()?;

    info!("OTAP Prototype Server starting on {}", addr);
    info!("Listening for:");
    info!("  - ArrowTracesService  (traces)");
    info!("  - ArrowLogsService    (logs)");
    info!("  - ArrowMetricsService (metrics)");

    tonic::transport::Server::builder()
        .add_service(ArrowTracesServiceServer::new(TracesService))
        .add_service(ArrowLogsServiceServer::new(LogsService))
        .add_service(ArrowMetricsServiceServer::new(MetricsService))
        .serve(addr)
        .await?;

    Ok(())
}
