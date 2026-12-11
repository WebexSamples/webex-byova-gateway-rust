use bytes::Bytes;

use crate::{audio, config::GecxTurnConfig};

const FRAME: usize = 160;

pub(super) fn samples(ms: u32) -> usize {
    ms as usize * (audio::RATE as usize / 1000)
}

pub(super) fn retain_tail(data: &mut Vec<u8>, length: usize) {
    data.drain(..data.len().saturating_sub(length));
}

enum Gate {
    Inspect,
    Hold(Vec<u8>),
    Open,
}

pub(super) struct LeadingAudio<'a> {
    config: &'a GecxTurnConfig,
    gate: Gate,
}

impl<'a> LeadingAudio<'a> {
    pub(super) fn new(config: &'a GecxTurnConfig) -> Self {
        let mut audio = Self {
            config,
            gate: Gate::Open,
        };
        audio.reset();
        audio
    }

    pub(super) fn reset(&mut self) {
        self.gate = if self.config.suppress_long_leading_audio {
            Gate::Inspect
        } else {
            Gate::Open
        };
    }

    pub(super) fn filter(&mut self, audio: Bytes) -> Bytes {
        if audio.is_empty() {
            return audio;
        }
        let min_lead = samples(self.config.output_leading_audio_min_ms);
        let preroll = samples(self.config.output_speech_preroll_ms);
        let start_frames = self.config.output_speech_start_frames;
        let threshold = self.config.output_speech_rms_threshold;
        let mut held = match &mut self.gate {
            Gate::Open => return audio,
            Gate::Inspect if audio.len() < min_lead => {
                self.gate = Gate::Open;
                return audio;
            }
            Gate::Inspect => {
                if above_threshold(&audio, threshold)
                    && let Some(offset) = speech_offset(&audio, threshold, start_frames)
                {
                    self.gate = Gate::Open;
                    return if offset < min_lead {
                        audio
                    } else {
                        audio.slice(offset.saturating_sub(preroll)..)
                    };
                }
                audio.to_vec()
            }
            Gate::Hold(tail) => {
                let mut joined = std::mem::take(tail);
                joined.extend(&audio);
                if let Some(offset) = speech_offset(&joined, threshold, start_frames) {
                    self.gate = Gate::Open;
                    return Bytes::from(joined).slice(offset.saturating_sub(preroll)..);
                }
                joined
            }
        };
        retain_tail(&mut held, preroll + FRAME * start_frames);
        self.gate = Gate::Hold(held);
        Bytes::new()
    }
}

fn above_threshold(samples: &[u8], threshold: u32) -> bool {
    let total: u64 = samples
        .iter()
        .map(|&sample| {
            let sample = i64::from(audio::from_mulaw(sample));
            (sample * sample) as u64
        })
        .sum();
    total >= u64::from(threshold).pow(2) * samples.len() as u64
}

fn speech_offset(audio: &[u8], threshold: u32, frames: usize) -> Option<usize> {
    let mut run = 0;
    for (index, frame) in audio.chunks_exact(FRAME).enumerate() {
        run = if above_threshold(frame, threshold) {
            run + 1
        } else {
            0
        };
        if run == frames {
            return Some((index + 1 - frames) * FRAME);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leading_audio_preserves_short_pauses_and_suppresses_long_silence() {
        let config = GecxTurnConfig::default();
        let mut audio = LeadingAudio::new(&config);
        let quiet = Bytes::from(vec![255; FRAME]);
        assert_eq!(audio.filter(quiet.clone()), quiet);
        audio.reset();
        assert!(
            audio
                .filter(Bytes::from(vec![255; samples(6000)]))
                .is_empty()
        );
        let speaking = vec![audio::to_mulaw(3000); FRAME * 2];
        let result = audio.filter(Bytes::from(speaking.clone()));
        assert_eq!(result.len(), samples(100) + speaking.len());
        assert!(result.ends_with(&speaking));
    }
}
