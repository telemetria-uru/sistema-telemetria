// protox compila el contrato en Rust puro: no hace falta instalar protoc.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=telemetry");
    let descriptors = protox::compile(["telemetry/v1/telemetry.proto"], ["."])?;
    tonic_prost_build::configure().compile_fds(descriptors)?;
    Ok(())
}
