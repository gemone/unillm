fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/unillm/plugin/v1/plugin.proto");
    tonic_prost_build::configure()
        .compile_protos(&["proto/unillm/plugin/v1/plugin.proto"], &["proto"])?;
    Ok(())
}
