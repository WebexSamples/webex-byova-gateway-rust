use std::{f64::consts::PI, path::Path};

use anyhow::{Result, ensure};
use bytes::Bytes;

use crate::proto::{VoiceInput, voice_input::VoiceEncoding};

pub const RATE: u32 = 8_000;
pub const MAX_FRAME: usize = 65_536;

pub fn decode(frame: &VoiceInput) -> Result<(u32, Vec<i16>)> {
    let rate = u32::try_from(frame.sample_rate_hertz)?;
    ensure!((8_000..=48_000).contains(&rate), "unsupported sample rate");
    ensure!(
        frame.caller_audio.len() <= MAX_FRAME,
        "audio frame too large"
    );
    let data = &frame.caller_audio;
    let samples = match VoiceEncoding::try_from(frame.encoding)? {
        VoiceEncoding::MulawFormat => data.iter().copied().map(from_mulaw).collect(),
        VoiceEncoding::AlawFormat => data.iter().copied().map(from_alaw).collect(),
        VoiceEncoding::Linear16Format => {
            ensure!(data.len().is_multiple_of(2), "unaligned PCM");
            linear_samples(data).collect()
        }
        VoiceEncoding::UnspecifiedFormat => anyhow::bail!("audio encoding is required"),
    };
    Ok((rate, samples))
}

pub fn linear_samples(data: &[u8]) -> impl Iterator<Item = i16> {
    data.chunks_exact(2)
        .map(|word| i16::from_le_bytes([word[0], word[1]]))
}

pub fn from_mulaw(value: u8) -> i16 {
    let value = !value;
    let magnitude = ((((value & 15) as i32) << 3) + 132) << ((value >> 4) & 7);
    let pcm = magnitude - 132;
    if value & 128 == 0 {
        pcm as i16
    } else {
        -pcm as i16
    }
}

pub(crate) fn to_alaw(value: i16) -> u8 {
    let pcm = i32::from(value);
    let sign_mask = if pcm >= 0 { 0xd5 } else { 0x55 };
    let magnitude = if pcm >= 0 { pcm } else { -pcm - 1 } as u32;
    let exponent = (magnitude.max(255).ilog2() - 7) as u8;
    let mantissa = (magnitude >> (u32::from(exponent.max(1)) + 3)) as u8 & 15;
    ((exponent << 4) | mantissa) ^ sign_mask
}

fn from_alaw(value: u8) -> i16 {
    let value = value ^ 0x55;
    let exponent = (value >> 4) & 7;
    let base = i16::from(value & 15) << 4;
    let pcm = match exponent {
        0 => base + 8,
        _ => (base + 264) << (exponent - 1),
    };
    if value & 128 == 0 { -pcm } else { pcm }
}

pub fn to_mulaw(value: i16) -> u8 {
    let sample = i32::from(value).abs().min(32635) as u32 + 132;
    let exponent = (24 - sample.leading_zeros()) as u8;
    let fraction = ((sample >> (exponent + 3)) & 15) as u8;
    !((u8::from(value < 0) << 7) | (exponent << 4) | fraction)
}

/// A streaming low-pass filter and fractional resampler. State survives chunk splits.
pub struct Resampler {
    source: u32,
    target: u32,
    phase: u32,
    previous: f64,
    history: [f64; 31],
    offset: usize,
    weights: [f64; 31],
}

impl Resampler {
    pub fn new(source: u32, target: u32) -> Self {
        let mut weights = [0.0; 31];
        if source > target {
            let cutoff = 0.46 * f64::from(target) / f64::from(source);
            for (index, weight) in weights.iter_mut().enumerate() {
                let distance = index as f64 - 15.0;
                let angle = 2.0 * PI * cutoff * distance;
                let sinc = if index == 15 {
                    1.0
                } else {
                    angle.sin() / angle
                };
                *weight = sinc * (0.54 - 0.46 * (2.0 * PI * index as f64 / 30.0).cos());
            }
            let scale = weights.iter().sum::<f64>();
            weights.iter_mut().for_each(|weight| *weight /= scale);
        }
        Self {
            source,
            target,
            phase: 0,
            previous: 0.0,
            history: [0.0; 31],
            offset: 0,
            weights,
        }
    }

    pub fn process(&mut self, samples: impl IntoIterator<Item = i16>) -> Vec<i16> {
        let samples = samples.into_iter();
        if self.source == self.target {
            return samples.collect();
        }
        let mut output = Vec::new();
        for value in samples {
            let mut value = f64::from(value);
            if self.source > self.target {
                self.offset = (self.offset + self.history.len() - 1) % self.history.len();
                self.history[self.offset] = value;
                value = self.history[self.offset..]
                    .iter()
                    .chain(&self.history[..self.offset])
                    .zip(self.weights)
                    .map(|(sample, weight)| sample * weight)
                    .sum();
            }
            self.phase += self.target;
            while self.phase >= self.source {
                self.phase -= self.source;
                let fraction = 1.0 - f64::from(self.phase) / f64::from(self.target);
                output.push((self.previous + (value - self.previous) * fraction).round() as i16);
            }
            self.previous = value;
        }
        output
    }
}

pub fn wav_mulaw(audio: &[u8]) -> Bytes {
    let length = audio.len() as u32;
    let mut wav = Vec::with_capacity(44 + audio.len());
    // WxCC gRPC playback uses the fixed 44-byte G.711 WAV header.
    wav.extend(b"RIFF");
    wav.extend((36 + length).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16_u32.to_le_bytes());
    wav.extend(7_u16.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(RATE.to_le_bytes());
    wav.extend(RATE.to_le_bytes());
    wav.extend([1, 0, 8, 0]);
    wav.extend(b"data");
    wav.extend(length.to_le_bytes());
    wav.extend(audio);
    wav.into()
}

pub fn load_prompt(path: &Path) -> Result<Bytes> {
    let mut wav = hound::WavReader::open(path)?;
    let spec = wav.spec();
    ensure!(
        spec.channels == 1
            && spec.bits_per_sample == 16
            && (8_000..=48_000).contains(&spec.sample_rate),
        "expected mono PCM16 WAV"
    );
    ensure!(
        wav.duration() <= spec.sample_rate * 30,
        "prompt exceeds 30 seconds"
    );
    let samples = wav.samples::<i16>().collect::<Result<Vec<_>, _>>()?;
    Ok(Resampler::new(spec.sample_rate, RATE)
        .process(samples)
        .into_iter()
        .map(to_mulaw)
        .collect())
}

const VAD_WINDOW: usize = 256;

pub struct VoiceActivity {
    model: Option<silero_vad_pure::SileroVad>,
    samples: [f32; VAD_WINDOW],
    offset: usize,
    threshold: f32,
    end_samples: usize,
    sound: usize,
    silence: usize,
    elapsed: usize,
    active: bool,
}

impl VoiceActivity {
    pub fn new(threshold: f32, end_ms: u32) -> Self {
        Self {
            model: None,
            samples: [0.0; VAD_WINDOW],
            offset: 0,
            threshold,
            end_samples: end_ms as usize * 8,
            sound: 0,
            silence: 0,
            elapsed: 0,
            active: false,
        }
    }

    pub fn observe(&mut self, audio: &[i16]) -> Result<(bool, bool)> {
        if audio.is_empty() {
            return Ok((false, false));
        }
        if self.model.is_none() {
            self.model = Some(silero_vad_pure::SileroVad::new(
                silero_vad_pure::SampleRate::Hz8000,
            )?);
        }
        let mut started = false;
        let mut ended = false;
        for &sample in audio {
            self.samples[self.offset] = f32::from(sample) / 32768.0;
            self.offset += 1;
            if self.offset < VAD_WINDOW {
                continue;
            }
            self.offset = 0;
            let probability = self
                .model
                .as_mut()
                .expect("VAD initialized")
                .process(&self.samples)?;
            if probability >= self.threshold {
                self.sound += VAD_WINDOW;
                self.silence = 0;
            } else {
                self.sound = 0;
                self.silence = (self.silence + VAD_WINDOW).min(self.end_samples);
            }
            if !self.active && self.sound >= 3 * VAD_WINDOW {
                self.active = true;
                started = true;
            }
            if self.active {
                self.elapsed += VAD_WINDOW;
                if self.silence >= self.end_samples || self.elapsed >= 120_000 {
                    ended |= self.end();
                }
            }
        }
        Ok((started, ended))
    }

    pub fn end(&mut self) -> bool {
        let active = self.active;
        self.active = false;
        self.elapsed = 0;
        self.sound = 0;
        self.silence = 0;
        active
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn g711_roundtrip_matches_codewords() {
        for value in 0..=255 {
            let expected = if value == 127 { 255 } else { value };
            assert_eq!(to_mulaw(from_mulaw(value)), expected);
            assert_eq!(to_alaw(from_alaw(value)), value);
        }
        let wav = wav_mulaw(&[255; 3]);
        assert_eq!(&wav[..4], b"RIFF");
        assert_eq!(&wav[36..40], b"data");
        assert_eq!(&wav[40..44], &3_u32.to_le_bytes());
        assert_eq!(&wav[44..], &[255; 3]);
    }

    #[test]
    fn silero_detects_recorded_voice_and_trailing_silence() {
        let audio = load_prompt(Path::new("audio/welcome.wav")).unwrap();
        let mut vad = VoiceActivity::new(0.5, 1000);
        let mut started = false;
        let mut ended = false;
        for frame in audio.chunks(160) {
            let samples: Vec<_> = frame.iter().copied().map(from_mulaw).collect();
            let (start, end) = vad.observe(&samples).unwrap();
            started |= start;
            ended |= end;
        }
        assert!(started);
        for _ in 0..65 {
            ended |= vad.observe(&[0; 160]).unwrap().1;
        }
        assert!(ended);
        let mut quiet = VoiceActivity::new(0.5, 1000);
        for _ in 0..50 {
            assert_eq!(quiet.observe(&[0; 160]).unwrap(), (false, false));
        }
    }

    #[test]
    fn resampling_is_invariant_to_frame_splits() {
        let signal: Vec<_> = (0..480).map(|i| (i * 31) as i16).collect();
        let expected = Resampler::new(24_000, RATE).process(signal.iter().copied());
        let mut streaming = Resampler::new(24_000, RATE);
        let actual: Vec<_> = signal
            .chunks(17)
            .flat_map(|frame| streaming.process(frame.iter().copied()))
            .collect();
        assert_eq!(expected, actual);
        assert_eq!(actual.len(), 160);
    }
}
