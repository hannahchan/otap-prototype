fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_protos(
            &["proto/opentelemetry/proto/experimental/arrow/v1/arrow_service.proto"],
            &["proto"],
        )?;
    Ok(())
}
