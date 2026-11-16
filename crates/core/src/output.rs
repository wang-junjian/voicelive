use crate::error::{CoreError, Result};
use crate::playback::speech_path;
use crate::run::RunContext;
use crate::time::monotonic_ns;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use simulmt_api::{LatencyMode, OutputConfig, PlaybackEvent, PlaybackEventType, TranslationEvent};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Debug)]
pub enum OutputSignal {
    Playback {
        event: PlaybackEvent,
        origin: Option<RunContext>,
    },
    QueueDepth(u32),
    Warning(String),
    Error(String),
    DrainBarrier(tokio::sync::oneshot::Sender<()>),
    Exited,
}

#[async_trait]
pub trait PlaybackControl: Send {
    fn playback_pid(&self) -> Option<u32>;
    async fn submit(&mut self, speech: SpeechSegment) -> Result<()>;
    async fn set_latency_mode(&mut self, mode: LatencyMode) -> Result<()>;
    async fn set_voice(&mut self, voice: String) -> Result<()>;
    async fn finish(&mut self) -> Result<()>;
    async fn pause(&mut self) -> Result<()>;
    async fn resume(&mut self) -> Result<()>;
    async fn flush(&mut self) -> Result<()>;
    async fn stop(&mut self) -> Result<()>;
}

pub struct OutputRunner;

pub struct OutputPaths<'a> {
    pub player_path: &'a Path,
    pub cache_dir: &'a Path,
}

impl OutputRunner {
    pub async fn start(
        config: &OutputConfig,
        paths: OutputPaths<'_>,
        latency_mode: LatencyMode,
        session_id: Uuid,
        epoch: u64,
        first_token: u64,
        sender: mpsc::Sender<OutputSignal>,
    ) -> Result<Box<dyn PlaybackControl>> {
        match config {
            OutputConfig::Mock => Ok(Box::new(MockOutput {
                sender,
                next_token: first_token.saturating_sub(1),
            })),
            OutputConfig::MacosSystem { voice, speech_rate } => MacOutput::start(MacOutputStart {
                player_path: paths.player_path.to_string_lossy().into_owned(),
                cache_dir: paths.cache_dir.to_string_lossy().into_owned(),
                voice: voice.clone(),
                speech_rate: *speech_rate,
                latency_mode,
                session_id,
                epoch,
                first_token,
                sender,
            })
            .await
            .map(|output| Box::new(output) as Box<dyn PlaybackControl>),
        }
    }
}

async fn finish_barrier(sender: &mpsc::Sender<OutputSignal>) -> Result<()> {
    let (ack, completed) = tokio::sync::oneshot::channel();
    sender
        .send(OutputSignal::DrainBarrier(ack))
        .await
        .map_err(|_| CoreError::Output("output event consumer stopped".into()))?;
    completed
        .await
        .map_err(|_| CoreError::Output("output drain barrier was dropped".into()))
}

struct MockOutput {
    sender: mpsc::Sender<OutputSignal>,
    next_token: u64,
}

#[async_trait]
impl PlaybackControl for MockOutput {
    fn playback_pid(&self) -> Option<u32> {
        None
    }

    async fn submit(&mut self, speech: SpeechSegment) -> Result<()> {
        let SpeechSegment { event, origin } = speech;
        self.next_token += 1;
        let token = self.next_token;
        for event_type in [
            PlaybackEventType::Queued,
            PlaybackEventType::Started,
            PlaybackEventType::Finished,
        ] {
            let _ = self
                .sender
                .send(OutputSignal::Playback {
                    event: PlaybackEvent {
                        event_type,
                        segment_id: event.segment_id.clone(),
                        token,
                        queue_duration_us: 0,
                        actual_start_mono_ns: Some(monotonic_ns()),
                        source_end_ns: event.source_end_ns,
                    },
                    origin: Some(origin),
                })
                .await;
        }
        Ok(())
    }
    async fn set_latency_mode(&mut self, _mode: LatencyMode) -> Result<()> {
        Ok(())
    }
    async fn set_voice(&mut self, _voice: String) -> Result<()> {
        Ok(())
    }
    async fn finish(&mut self) -> Result<()> {
        finish_barrier(&self.sender).await
    }
    async fn pause(&mut self) -> Result<()> {
        Ok(())
    }
    async fn resume(&mut self) -> Result<()> {
        Ok(())
    }
    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    async fn stop(&mut self) -> Result<()> {
        Ok(())
    }
}

enum OutputRequest {
    Speak(SpeechSegment),
    SetMode(LatencyMode),
    SetVoice(String),
    Finish(tokio::sync::oneshot::Sender<Result<()>>),
    Flush(tokio::sync::oneshot::Sender<()>),
}

struct SpeechAssembler {
    pending: Option<SpeechSegment>,
    emitted: u64,
    mode: LatencyMode,
}

impl Default for SpeechAssembler {
    fn default() -> Self {
        Self {
            pending: None,
            emitted: 0,
            mode: LatencyMode::Balanced,
        }
    }
}

impl SpeechAssembler {
    fn push(&mut self, speech: SpeechSegment) -> Option<SpeechSegment> {
        if let Some(pending) = self.pending.as_mut() {
            let SpeechSegment { event, origin } = speech;
            append_delta(&mut pending.event.source_text, &event.source_text);
            append_delta(&mut pending.event.translated_text, &event.translated_text);
            pending.event.segment_id = event.segment_id;
            pending.event.source_end_ns = event.source_end_ns.or(pending.event.source_end_ns);
            pending.event.generation_started_ns = event.generation_started_ns;
            pending.event.generation_finished_ns = event.generation_finished_ns;
            pending.event.generation_duration_us = event.generation_duration_us;
            pending.origin = origin;
        } else {
            self.pending = Some(speech);
        }
        let pending = &self.pending.as_ref().expect("speech pending").event;

        let duration_us = pending
            .source_start_ns
            .zip(pending.source_end_ns)
            .map(|(start, end)| (end - start).max(0) / 1_000)
            .unwrap_or(0);
        let target_us = match (self.mode, self.emitted) {
            (LatencyMode::LowLatency, _) => 1_600_000,
            (LatencyMode::Balanced, 0) => 1_600_000,
            (LatencyMode::Balanced, _) => 2_400_000,
            (LatencyMode::Complete, _) => 4_800_000,
        };
        let text = pending.translated_text.trim();
        let word_count = text.split_whitespace().count();
        let sentence_end = ends_with(text, &['.', '!', '?', '。', '！', '？']);
        let clause_end = ends_with(text, &[',', ';', ':', '，', '；', '：']);
        let (character_limit, word_limit) = match self.mode {
            LatencyMode::LowLatency => (28, 12),
            LatencyMode::Balanced => (36, 16),
            LatencyMode::Complete => (80, 32),
        };
        if sentence_end
            || (clause_end && duration_us >= 1_600_000)
            || duration_us >= target_us
            || text.chars().count() >= character_limit
            || word_count >= word_limit
        {
            self.emitted += 1;
            return self.pending.take();
        }
        None
    }

    fn finish(&mut self) -> Option<SpeechSegment> {
        self.pending.take()
    }

    fn clear(&mut self) {
        self.pending = None;
        self.emitted = 0;
    }
}

fn append_delta(text: &mut String, delta: &str) {
    let delta = delta.trim();
    if delta.is_empty() {
        return;
    }
    let needs_space = text
        .chars()
        .last()
        .zip(delta.chars().next())
        .is_some_and(|(left, right)| left.is_ascii_alphanumeric() && right.is_ascii_alphanumeric());
    if !text.is_empty() && needs_space {
        text.push(' ');
    }
    text.push_str(delta);
}

fn ends_with(text: &str, punctuation: &[char]) -> bool {
    text.trim_end_matches(|character: char| {
        matches!(character, '"' | '\'' | '”' | '’' | '）' | ')' | ']' | '}')
    })
    .trim_end()
    .chars()
    .last()
    .is_some_and(|character| punctuation.contains(&character))
}

fn latency_mode_name(mode: LatencyMode) -> &'static str {
    match mode {
        LatencyMode::LowLatency => "low_latency",
        LatencyMode::Balanced => "balanced",
        LatencyMode::Complete => "complete",
    }
}

#[derive(Clone)]
pub struct SpeechSegment {
    pub event: TranslationEvent,
    pub origin: RunContext,
}

struct MacOutput {
    child: Option<Child>,
    writer: Arc<Mutex<ChildStdin>>,
    worker: JoinHandle<()>,
    reader: JoinHandle<()>,
    queue: mpsc::Sender<OutputRequest>,
    signal_sender: mpsc::Sender<OutputSignal>,
    pid: u32,
}

#[derive(Debug, Serialize)]
struct PlayerCommand<'a> {
    cmd: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    voice: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rate: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    latency_mode: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct PlayerEvent {
    #[serde(rename = "type")]
    kind: String,
    token: Option<u64>,
    message: Option<String>,
    depth: Option<u32>,
}

struct MacOutputStart {
    player_path: String,
    cache_dir: String,
    voice: Option<String>,
    speech_rate: Option<u32>,
    latency_mode: LatencyMode,
    session_id: Uuid,
    epoch: u64,
    first_token: u64,
    sender: mpsc::Sender<OutputSignal>,
}

impl MacOutput {
    async fn start(options: MacOutputStart) -> Result<Self> {
        let MacOutputStart {
            player_path,
            cache_dir,
            voice,
            speech_rate,
            latency_mode,
            session_id,
            epoch,
            first_token,
            sender,
        } = options;
        if !Path::new(&player_path).exists() {
            return Err(CoreError::InvalidConfig(format!(
                "TTS player not found: {player_path}"
            )));
        }
        tokio::fs::create_dir_all(&cache_dir).await?;
        let mut child = Command::new(&player_path)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| CoreError::Output(format!("failed to start player: {e}")))?;
        let pid = child
            .id()
            .ok_or_else(|| CoreError::Output("player PID unavailable".into()))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| CoreError::Output("missing player stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| CoreError::Output("missing player stdout".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| CoreError::Output("missing player stderr".into()))?;
        let writer = Arc::new(Mutex::new(stdin));
        let segments = Arc::new(Mutex::new(HashMap::<u64, SpeechSegment>::new()));
        let reader_segments = Arc::clone(&segments);
        let reader_sender = sender.clone();
        let reader = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(event) = serde_json::from_str::<PlayerEvent>(&line) else {
                    continue;
                };
                let token = event.token.unwrap_or(0);
                let translation = reader_segments.lock().await.get(&token).cloned();
                let segment_id = translation
                    .as_ref()
                    .map(|item| item.event.segment_id.clone())
                    .unwrap_or_else(|| "prime".into());
                let kind = match event.kind.as_str() {
                    "started" => Some(PlaybackEventType::Started),
                    "done" => Some(PlaybackEventType::Finished),
                    "cancelled" => Some(PlaybackEventType::Cancelled),
                    _ => None,
                };
                if let Some(event_type) = kind {
                    let now = monotonic_ns();
                    let queue_duration_us = translation
                        .as_ref()
                        .filter(|_| event_type == PlaybackEventType::Started)
                        .map(|item| (now - item.event.generation_finished_ns).max(0) as u64)
                        .unwrap_or(0);
                    let _ = reader_sender
                        .send(OutputSignal::Playback {
                            event: PlaybackEvent {
                                event_type,
                                segment_id,
                                token,
                                queue_duration_us,
                                actual_start_mono_ns: Some(now),
                                source_end_ns: translation
                                    .as_ref()
                                    .and_then(|item| item.event.source_end_ns),
                            },
                            origin: translation.as_ref().map(|item| item.origin),
                        })
                        .await;
                    if event.kind == "done" || event.kind == "cancelled" {
                        reader_segments.lock().await.remove(&token);
                    }
                } else if event.kind == "queue" {
                    let _ = reader_sender
                        .send(OutputSignal::QueueDepth(event.depth.unwrap_or(0)))
                        .await;
                } else if event.kind == "error" {
                    if token != 0 {
                        let _ = reader_sender
                            .send(OutputSignal::Playback {
                                event: PlaybackEvent {
                                    event_type: PlaybackEventType::Failed,
                                    segment_id,
                                    token,
                                    queue_duration_us: 0,
                                    actual_start_mono_ns: None,
                                    source_end_ns: translation
                                        .as_ref()
                                        .and_then(|item| item.event.source_end_ns),
                                },
                                origin: translation.as_ref().map(|item| item.origin),
                            })
                            .await;
                        reader_segments.lock().await.remove(&token);
                    }
                    let _ = reader_sender
                        .send(OutputSignal::Error(
                            event.message.unwrap_or_else(|| "player error".into()),
                        ))
                        .await;
                }
            }
            let _ = reader_sender.send(OutputSignal::Exited).await;
        });
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::info!(target: "tts_host", "{line}");
            }
        });

        let (queue, mut receiver) = mpsc::channel::<OutputRequest>(32);
        let worker_writer = Arc::clone(&writer);
        let worker_sender = sender.clone();
        let worker_cache = PathBuf::from(cache_dir.as_str());
        let mut worker_voice = voice.unwrap_or_else(|| "Tingting".into());
        let worker = tokio::spawn(async move {
            let mut next_token = first_token;
            let mut assembler = SpeechAssembler {
                mode: latency_mode,
                ..SpeechAssembler::default()
            };
            while let Some(request) = receiver.recv().await {
                let mut finish_ack = None;
                let mut command_result = Ok(());
                let event = match request {
                    OutputRequest::Speak(speech)
                        if speech.event.epoch == epoch
                            && speech.event.epoch == speech.origin.epoch
                            && speech.event.speakable
                            && !speech.event.translated_text.trim().is_empty() =>
                    {
                        assembler.push(speech)
                    }
                    OutputRequest::Speak(_) => None,
                    OutputRequest::SetMode(mode) => {
                        assembler.mode = mode;
                        None
                    }
                    OutputRequest::SetVoice(voice) => {
                        worker_voice = voice;
                        None
                    }
                    OutputRequest::Finish(ack) => {
                        finish_ack = Some(ack);
                        assembler.finish()
                    }
                    OutputRequest::Flush(ack) => {
                        assembler.clear();
                        let _ = ack.send(());
                        None
                    }
                };
                if let Some(speech) = event {
                    let SpeechSegment { event, origin } = speech;
                    let token = next_token;
                    next_token += 1;
                    let source_duration_ms = event
                        .source_start_ns
                        .zip(event.source_end_ns)
                        .map(|(start, end)| ((end - start).max(0) / 1_000_000) as u64);
                    segments.lock().await.insert(
                        token,
                        SpeechSegment {
                            event: event.clone(),
                            origin,
                        },
                    );
                    let path = speech_path(&worker_cache, session_id, token);
                    let command = PlayerCommand {
                        cmd: "speak",
                        token: Some(token),
                        path: path.to_str(),
                        text: Some(&event.translated_text),
                        voice: Some(&worker_voice),
                        rate: speech_rate,
                        source_duration_ms,
                        latency_mode: Some(latency_mode_name(assembler.mode)),
                    };
                    match serde_json::to_string(&command) {
                        Ok(mut line) => {
                            line.push('\n');
                            let mut guard = worker_writer.lock().await;
                            match guard.write_all(line.as_bytes()).await {
                                Ok(()) => {
                                    let _ = worker_sender
                                        .send(OutputSignal::Playback {
                                            event: PlaybackEvent {
                                                event_type: PlaybackEventType::Queued,
                                                segment_id: event.segment_id.clone(),
                                                token,
                                                queue_duration_us: 0,
                                                actual_start_mono_ns: None,
                                                source_end_ns: event.source_end_ns,
                                            },
                                            origin: Some(origin),
                                        })
                                        .await;
                                }
                                Err(error) => {
                                    let message = error.to_string();
                                    let _ = worker_sender
                                        .send(OutputSignal::Error(message.clone()))
                                        .await;
                                    command_result = Err(CoreError::Output(message));
                                }
                            }
                        }
                        Err(error) => {
                            let message = error.to_string();
                            let _ = worker_sender
                                .send(OutputSignal::Error(message.clone()))
                                .await;
                            command_result = Err(CoreError::Protocol(message));
                        }
                    }
                }
                if let Some(ack) = finish_ack {
                    let _ = ack.send(command_result);
                }
            }
        });

        let output = Self {
            child: Some(child),
            writer,
            worker,
            reader,
            queue,
            signal_sender: sender,
            pid,
        };
        // The player is a separate process and defaults to balanced. Send the
        // session's initial policy explicitly; otherwise a policy selected
        // before startup never affects playback until the user changes it.
        output
            .send_command(PlayerCommand {
                cmd: "policy",
                token: None,
                path: None,
                text: None,
                voice: None,
                rate: None,
                source_duration_ms: None,
                latency_mode: Some(latency_mode_name(latency_mode)),
            })
            .await?;
        output.prime(&cache_dir).await?;
        Ok(output)
    }

    async fn prime(&self, cache_dir: &str) -> Result<()> {
        let path = Path::new(cache_dir).join("player-prime.wav");
        if !path.exists() {
            let spec = hound::WavSpec {
                channels: 1,
                sample_rate: 24_000,
                bits_per_sample: 16,
                sample_format: hound::SampleFormat::Int,
            };
            let mut wav = hound::WavWriter::create(&path, spec)
                .map_err(|e| CoreError::Output(e.to_string()))?;
            for n in 0..48_000 {
                let value = (80.0
                    * (2.0 * std::f64::consts::PI * 440.0 * n as f64 / 24_000.0).sin())
                    as i16;
                wav.write_sample(value)
                    .map_err(|e| CoreError::Output(e.to_string()))?;
            }
            wav.finalize()
                .map_err(|e| CoreError::Output(e.to_string()))?;
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        self.send_command(PlayerCommand {
            cmd: "play",
            token: Some(0),
            path: path.to_str(),
            text: None,
            voice: None,
            rate: None,
            source_duration_ms: None,
            latency_mode: None,
        })
        .await?;
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        Ok(())
    }

    async fn send_command(&self, command: PlayerCommand<'_>) -> Result<()> {
        let mut line =
            serde_json::to_string(&command).map_err(|e| CoreError::Protocol(e.to_string()))?;
        line.push('\n');
        let mut writer = self.writer.lock().await;
        writer.write_all(line.as_bytes()).await?;
        writer.flush().await?;
        Ok(())
    }
}

#[async_trait]
impl PlaybackControl for MacOutput {
    fn playback_pid(&self) -> Option<u32> {
        Some(self.pid)
    }

    async fn submit(&mut self, speech: SpeechSegment) -> Result<()> {
        self.queue
            .try_send(OutputRequest::Speak(speech))
            .map_err(|_| CoreError::Output("TTS queue is full".into()))?;
        Ok(())
    }

    async fn set_latency_mode(&mut self, mode: LatencyMode) -> Result<()> {
        self.queue
            .send(OutputRequest::SetMode(mode))
            .await
            .map_err(|_| CoreError::Output("TTS worker stopped".into()))?;
        self.send_command(PlayerCommand {
            cmd: "policy",
            token: None,
            path: None,
            text: None,
            voice: None,
            rate: None,
            source_duration_ms: None,
            latency_mode: Some(latency_mode_name(mode)),
        })
        .await
    }

    async fn set_voice(&mut self, voice: String) -> Result<()> {
        self.queue
            .send(OutputRequest::SetVoice(voice))
            .await
            .map_err(|_| CoreError::Output("TTS worker stopped".into()))
    }

    async fn finish(&mut self) -> Result<()> {
        let (ack, completed) = tokio::sync::oneshot::channel();
        self.queue
            .send(OutputRequest::Finish(ack))
            .await
            .map_err(|_| CoreError::Output("TTS worker stopped".into()))?;
        completed
            .await
            .map_err(|_| CoreError::Output("TTS worker dropped finish acknowledgement".into()))??;
        finish_barrier(&self.signal_sender).await
    }

    async fn pause(&mut self) -> Result<()> {
        self.send_command(PlayerCommand {
            cmd: "pause",
            token: None,
            path: None,
            text: None,
            voice: None,
            rate: None,
            source_duration_ms: None,
            latency_mode: None,
        })
        .await
    }

    async fn resume(&mut self) -> Result<()> {
        self.send_command(PlayerCommand {
            cmd: "resume",
            token: None,
            path: None,
            text: None,
            voice: None,
            rate: None,
            source_duration_ms: None,
            latency_mode: None,
        })
        .await
    }

    async fn flush(&mut self) -> Result<()> {
        let (ack, completed) = tokio::sync::oneshot::channel();
        self.queue
            .send(OutputRequest::Flush(ack))
            .await
            .map_err(|_| CoreError::Output("TTS worker stopped".into()))?;
        completed
            .await
            .map_err(|_| CoreError::Output("TTS worker dropped flush acknowledgement".into()))?;
        self.send_command(PlayerCommand {
            cmd: "flush",
            token: None,
            path: None,
            text: None,
            voice: None,
            rate: None,
            source_duration_ms: None,
            latency_mode: None,
        })
        .await
    }

    async fn stop(&mut self) -> Result<()> {
        let _ = self
            .send_command(PlayerCommand {
                cmd: "flush",
                token: None,
                path: None,
                text: None,
                voice: None,
                rate: None,
                source_duration_ms: None,
                latency_mode: None,
            })
            .await;
        self.worker.abort();
        self.reader.abort();
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simulmt_api::TranslationEventType;

    fn event(index: i64, source: &str, target: &str) -> TranslationEvent {
        TranslationEvent {
            session_id: Uuid::nil(),
            epoch: 1,
            source_generation: 0,
            segment_id: format!("segment-{index}"),
            revision: 0,
            event_type: TranslationEventType::Append,
            source_text: source.into(),
            translated_text: target.into(),
            source_start_ns: Some(index * 800_000_000),
            source_end_ns: Some((index + 1) * 800_000_000),
            generation_started_ns: index,
            generation_finished_ns: index + 1,
            generation_duration_us: 100,
            speakable: true,
        }
    }

    fn test_origin() -> RunContext {
        RunContext {
            session_id: Uuid::nil(),
            run_id: Uuid::nil(),
            epoch: 1,
            source_generation: 0,
        }
    }

    fn test_push(
        assembler: &mut SpeechAssembler,
        event: TranslationEvent,
    ) -> Option<TranslationEvent> {
        assembler
            .push(SpeechSegment {
                event,
                origin: test_origin(),
            })
            .map(|speech| speech.event)
    }

    fn test_finish(assembler: &mut SpeechAssembler) -> Option<TranslationEvent> {
        assembler.finish().map(|speech| speech.event)
    }

    #[test]
    fn speech_emits_a_complete_sentence_without_waiting() {
        let mut assembler = SpeechAssembler::default();
        let speech = test_push(
            &mut assembler,
            event(0, "A complete sentence.", "一个完整的句子。"),
        )
        .expect("complete sentence");
        assert_eq!(speech.translated_text, "一个完整的句子。");
        assert_eq!(speech.source_end_ns, Some(800_000_000));
    }

    #[test]
    fn speech_uses_a_short_first_phrase_then_longer_follow_up_phrases() {
        let mut assembler = SpeechAssembler::default();
        assert!(test_push(&mut assembler, event(0, "first", "第一")).is_none());
        let first = test_push(&mut assembler, event(1, "second", "第二")).expect("first phrase");
        assert_eq!(first.translated_text, "第一第二");
        assert_eq!(first.source_start_ns, Some(0));
        assert_eq!(first.source_end_ns, Some(1_600_000_000));
        assert_eq!(first.segment_id, "segment-1");

        assert!(test_push(&mut assembler, event(2, "third", "第三")).is_none());
        assert!(test_push(&mut assembler, event(3, "fourth", "第四")).is_none());
        let second = test_push(&mut assembler, event(4, "fifth", "第五")).expect("second phrase");
        assert_eq!(second.translated_text, "第三第四第五");
        assert_eq!(second.source_end_ns, Some(4_000_000_000));
        assert_eq!(second.source_start_ns, Some(1_600_000_000));
    }

    #[test]
    fn finish_releases_a_short_trailing_phrase_and_flush_discards_it() {
        let mut assembler = SpeechAssembler::default();
        assert!(test_push(&mut assembler, event(0, "short", "短句")).is_none());
        assert_eq!(test_finish(&mut assembler).unwrap().translated_text, "短句");
        assert!(test_push(&mut assembler, event(1, "stale", "旧内容")).is_none());
        assembler.clear();
        assert!(test_finish(&mut assembler).is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn flush_acknowledges_prior_core_speech_before_native_flush() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let player = root.path().join("fake-player.py");
        let commands = root.path().join("commands.jsonl");
        let script = format!(
            r#"#!/usr/bin/env python3
import json
import sys
from pathlib import Path

for line in sys.stdin:
    command = json.loads(line)
    with Path({commands:?}).open("a", encoding="utf-8") as output:
        output.write(json.dumps({{"cmd": command["cmd"]}}) + "\n")
"#,
            commands = commands.to_string_lossy().to_string()
        );
        tokio::fs::write(&player, script).await.unwrap();
        let mut permissions = std::fs::metadata(&player).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&player, permissions).unwrap();
        let (sender, mut receiver) = mpsc::channel(64);
        let mut output = MacOutput::start(MacOutputStart {
            player_path: player.to_string_lossy().into_owned(),
            cache_dir: root.path().to_string_lossy().into_owned(),
            voice: None,
            speech_rate: None,
            latency_mode: LatencyMode::Balanced,
            session_id: Uuid::nil(),
            epoch: 1,
            first_token: 1,
            sender,
        })
        .await
        .unwrap();

        let origin = crate::run::RunContext {
            session_id: Uuid::nil(),
            run_id: Uuid::new_v4(),
            epoch: 1,
            source_generation: 7,
        };
        output
            .submit(SpeechSegment {
                event: event(0, "complete", "完整句子。"),
                origin,
            })
            .await
            .unwrap();
        output.flush().await.unwrap();
        let playback = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Some(OutputSignal::Playback { event, origin }) = receiver.recv().await
                    && event.token == 1
                    && event.event_type == PlaybackEventType::Queued
                {
                    break (event, origin);
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(playback.1, Some(origin));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if tokio::fs::read_to_string(&commands)
                    .await
                    .map(|contents| contents.lines().count() >= 4)
                    .unwrap_or(false)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let commands = tokio::fs::read_to_string(&commands).await.unwrap();
        let commands = commands
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["cmd"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect::<Vec<_>>();
        let speak = commands
            .iter()
            .position(|command| command == "speak")
            .unwrap();
        let flush = commands
            .iter()
            .position(|command| command == "flush")
            .unwrap();
        assert!(
            speak < flush,
            "Core speech must reach the player before native flush: {commands:?}"
        );
        output.stop().await.unwrap();
    }
}
