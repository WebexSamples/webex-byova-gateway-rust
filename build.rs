fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes([
        ".com.cisco.wcc.ccai.media.v1.VoiceInput.caller_audio",
        ".com.cisco.wcc.ccai.media.v1.Prompt.audio_content",
    ]);
    tonic_prost_build::configure().compile_with_config(
        config,
        &["proto/voicevirtualagent.proto"],
        &["proto"],
    )?;
    Ok(())
}
