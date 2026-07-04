fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::compile_protos("proto/solarpower.proto")?;
    tonic_build::compile_protos("proto/permissions.proto")?;
    Ok(())
}