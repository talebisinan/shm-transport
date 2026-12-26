fn main() -> Result<(), Box<dyn std::error::Error>> {
    // SAFETY: nothing else runs in this process.
    unsafe { std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?) };
    tonic_prost_build::configure().bytes(".").compile_protos(&["proto/echo.proto"], &["proto"])?;
    Ok(())
}
