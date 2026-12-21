#![allow(dead_code)] // The checker intentionally exercises a subset of the included real module.

//! Exhaustively replays bounded lifecycle sequences against the real CaptureRun.
//!
//! The translator and playback traits are production-boundary stubs. All state,
//! epoch, admission, and commit decisions come from crates/core/src/run.rs.

use simulmt_api::{TranslationEvent, TranslationEventType};
use uuid::Uuid;

mod error {
    #[derive(Debug, thiserror::Error)]
    pub enum CoreError {
        #[error("invalid state: {0}")]
        InvalidState(String),
        #[error("invalid configuration: {0}")]
        InvalidConfig(String),
        #[error("translator error: {0}")]
        Translator(String),
    }

    pub type Result<T> = std::result::Result<T, CoreError>;
}

mod output {
    use crate::error::Result;
    use async_trait::async_trait;
    use simulmt_api::LatencyMode;

    // run.rs never inspects this boundary type; its real definition lives in
    // crates/core/src/output.rs and remains outside this check's scope.
    pub struct SpeechSegment;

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
}

mod translator {
    use crate::error::Result;
    use async_trait::async_trait;
    use simulmt_api::{AudioFrame, TranslationEvent};
    use tokio::sync::mpsc;
    use uuid::Uuid;

    #[derive(Debug)]
    pub enum TranslatorSignal {
        Ready,
        Translation(TranslationEvent),
        Completed {
            duration_us: u32,
            context_position: u32,
        },
        ContextRotated,
        ModelRestarted,
        SourceReset {
            epoch: u64,
            source_generation: u64,
        },
        StreamEnded(String),
        Warning(String),
    }

    #[async_trait]
    pub trait RunningTranslator: Send {
        async fn push_audio(&mut self, frame: AudioFrame) -> Result<()>;
        async fn recover(&mut self) -> Result<()>;
        async fn reset_source(&mut self, source_generation: u64) -> Result<()>;
        async fn reattach(
            &mut self,
            session_id: Uuid,
            epoch: u64,
            source_generation: u64,
            sender: mpsc::Sender<TranslatorSignal>,
        ) -> Result<()>;
        async fn set_direction(&mut self, direction: &str, source_generation: u64)
            -> Result<()>;
        async fn stop(&mut self) -> Result<()>;
    }
}

mod run {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../crates/core/src/run.rs"
    ));
}

use run::{CaptureRun, RunContext, TranslationRejection};

const DEPTH: usize = 6;

#[derive(Clone, Copy, Debug)]
enum Action {
    Begin,
    Activate,
    Drain,
    Close,
    Invalidate,
    SubmitCurrent,
    SubmitStaleEpoch,
}

impl Action {
    const ALL: [Action; 7] = [
        Action::Begin,
        Action::Activate,
        Action::Drain,
        Action::Close,
        Action::Invalidate,
        Action::SubmitCurrent,
        Action::SubmitStaleEpoch,
    ];

    fn name(self) -> &'static str {
        match self {
            Action::Begin => "Begin",
            Action::Activate => "Activate",
            Action::Drain => "Drain",
            Action::Close => "Close",
            Action::Invalidate => "Invalidate",
            Action::SubmitCurrent => "SubmitCurrent",
            Action::SubmitStaleEpoch => "SubmitStaleEpoch",
        }
    }
}

#[derive(Default)]
struct Stats {
    sequences: usize,
    submissions: usize,
    admissions: usize,
}

struct Violation {
    sequence: Vec<Action>,
    step: usize,
    detail: String,
}

fn detached_context() -> RunContext {
    RunContext {
        session_id: Uuid::nil(),
        run_id: Uuid::nil(),
        epoch: 0,
        source_generation: 0,
    }
}

fn translation(context: RunContext) -> TranslationEvent {
    TranslationEvent {
        session_id: context.session_id,
        epoch: context.epoch,
        source_generation: context.source_generation,
        segment_id: "formal-local-0".into(),
        revision: 0,
        event_type: TranslationEventType::Append,
        source_text: "formal source".into(),
        translated_text: "formal target".into(),
        source_start_ns: Some(0),
        source_end_ns: Some(100_000_000),
        generation_started_ns: 0,
        generation_finished_ns: 0,
        generation_duration_us: 0,
        speakable: false,
    }
}

async fn check_submission(
    run: &CaptureRun,
    candidate: RunContext,
    stats: &mut Stats,
) -> Result<(), String> {
    stats.submissions += 1;
    let current = run.current_context().await;
    let committable = match current {
        Some(context) => run.commit(context).await.is_ok(),
        None => false,
    };
    let must_be_accepted = committable && current == Some(candidate);
    let context_description = format!(
        "candidate epoch={}, current={:?}, immediately_committable={}",
        candidate.epoch,
        current.map(|context| (context.epoch, context.source_generation)),
        committable
    );

    match run.accept_translation(translation(candidate)).await {
        Ok(admission) if !must_be_accepted => Err(format!(
            "accepted a translation without a current commit capability: {context_description}"
        )),
        Ok(admission) => {
            if run.commit(admission.context).await.is_err() {
                return Err(format!(
                    "accepted translation could not commit immediately: {context_description}"
                ));
            }
            stats.admissions += 1;
            Ok(())
        }
        Err(TranslationRejection::Stale) if must_be_accepted => Err(format!(
            "rejected a current committable translation as stale: {context_description}"
        )),
        Err(TranslationRejection::Contract(error)) => Err(format!(
            "contract error instead of the admission contract: {error}; {context_description}"
        )),
        Err(TranslationRejection::Stale) => Ok(()),
    }
}

async fn check_sequence(sequence: &[Action], stats: &mut Stats) -> Result<(), Violation> {
    let run = CaptureRun::new(Uuid::nil(), 0);
    let mut contexts = Vec::new();

    for (index, action) in sequence.iter().copied().enumerate() {
        let result = match action {
            Action::Begin => {
                contexts.push(run.begin().await);
                Ok(())
            }
            Action::Activate => {
                if let Some(context) = run.current_context().await {
                    let _ = run.activate(context).await;
                }
                Ok(())
            }
            Action::Drain => {
                if let Some(context) = run.current_context().await {
                    let _ = run.begin_drain(context.epoch).await;
                }
                Ok(())
            }
            Action::Close => {
                if let Some(context) = run.current_context().await {
                    let _ = run.close(context.epoch).await;
                }
                Ok(())
            }
            Action::Invalidate => {
                run.invalidate().await;
                Ok(())
            }
            Action::SubmitCurrent => {
                let candidate = run.current_context().await.unwrap_or_else(detached_context);
                check_submission(&run, candidate, stats).await
            }
            Action::SubmitStaleEpoch => {
                let candidate = run
                    .current_context()
                    .await
                    .map(|current| RunContext {
                        epoch: current.epoch.saturating_sub(1),
                        ..current
                    })
                    .or_else(|| contexts.last().copied())
                    .unwrap_or_else(detached_context);
                check_submission(&run, candidate, stats).await
            }
        };

        if let Err(detail) = result {
            return Err(Violation {
                sequence: sequence.to_vec(),
                step: index + 1,
                detail,
            });
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut stats = Stats::default();
    let total = Action::ALL.len().pow(DEPTH as u32);

    for encoded in 0..total {
        let mut value = encoded;
        let sequence: Vec<Action> = (0..DEPTH)
            .map(|_| {
                let action = Action::ALL[value % Action::ALL.len()];
                value /= Action::ALL.len();
                action
            })
            .collect();
        stats.sequences += 1;
        if let Err(violation) = check_sequence(&sequence, &mut stats).await {
            let actions = violation
                .sequence
                .iter()
                .map(|action| action.name())
                .collect::<Vec<_>>()
                .join(" -> ");
            eprintln!("INVARIANT VIOLATION: accepted translations must be current and immediately committable");
            eprintln!("sequence: {actions}");
            eprintln!("step: {}", violation.step);
            eprintln!("detail: {}", violation.detail);
            std::process::exit(1);
        }
    }

    println!("{{");
    println!("  \"ok\": true,");
    println!("  \"tool\": \"exhaustive-real-code-replay\",");
    println!("  \"depth\": {DEPTH},");
    println!("  \"actions\": {},", Action::ALL.len());
    println!("  \"sequences_checked\": {},", stats.sequences);
    println!("  \"submissions_checked\": {},", stats.submissions);
    println!("  \"admissions_checked\": {},", stats.admissions);
    println!("  \"invariant\": \"accepted translation is current and immediately committable\"");
    println!("}}");
}
