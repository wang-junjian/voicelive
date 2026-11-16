use crate::error::{CoreError, Result};
use crate::output::PlaybackControl;
use crate::translator::RunningTranslator;
use async_trait::async_trait;
use simulmt_api::{AudioFrame, TranslationEvent};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunContext {
    pub session_id: Uuid,
    pub run_id: Uuid,
    pub epoch: u64,
    pub source_generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunPhase {
    Idle,
    Candidate,
    Active,
    Draining,
    Sealing,
}

#[derive(Debug)]
pub enum AudioRejection {
    Stale,
    Contract(CoreError),
}

pub struct AudioAdmission {
    pub captured_duration_us: u64,
    pub context: RunContext,
}

#[derive(Debug)]
pub enum TranslationRejection {
    Stale,
    Contract(CoreError),
}

pub struct TranslationAdmission {
    pub event: TranslationEvent,
    pub context: RunContext,
}

#[derive(Debug)]
pub struct StaleRunContext;

#[derive(Debug)]
pub enum RunError {
    Rejected(CoreError),
    Fatal(CoreError),
}

pub struct DirectionIntent {
    pub changes_model_context: bool,
    pub voice: Option<String>,
}

#[async_trait]
pub trait RunHooks: Send + Sync {
    async fn persist_direction(&self, direction: &str) -> Result<DirectionIntent>;
    async fn flush_sealed_subtitle(&self) -> Result<()>;
    async fn reset_sealed_chunker(&self) -> Result<()>;
    async fn clear_sealed_playback(&self) -> Result<()>;
}

pub struct RunResources<'a> {
    pub translator: Option<&'a mut dyn RunningTranslator>,
    pub output: Option<&'a mut dyn PlaybackControl>,
    pub hooks: &'a dyn RunHooks,
}

pub struct RunCommit {
    _guard: OwnedRwLockReadGuard<()>,
}

struct SourceTransition {
    previous: RunContext,
    next: RunContext,
    resume_phase: RunPhase,
    offset_us: u64,
    _guard: OwnedRwLockWriteGuard<()>,
}

struct TransitionSpec {
    flush_speech: bool,
    voice: Option<String>,
    direction: Option<String>,
}

struct RunState {
    phase: RunPhase,
    context: Option<RunContext>,
    next_source_generation: u64,
    captured_duration_us: u64,
    generation_offsets_us: HashMap<(u64, u64), u64>,
    segments: HashSet<(u64, String)>,
    latest_segment_start_us: Option<u64>,
}

/// Owns capture-run identity, source generations and the cumulative media clock.
/// Lifecycle resources stay in CaptureRuntime; all decisions about which data may write
/// to a run, and where that data belongs on its timeline, are made here.
pub struct CaptureRun {
    session_id: Uuid,
    epoch: AtomicU64,
    state: Mutex<RunState>,
    commit_gate: Arc<RwLock<()>>,
}

impl CaptureRun {
    pub fn new(session_id: Uuid, captured_duration_us: u64) -> Self {
        Self {
            session_id,
            epoch: AtomicU64::new(1),
            state: Mutex::new(RunState {
                phase: RunPhase::Idle,
                context: None,
                next_source_generation: 0,
                captured_duration_us,
                generation_offsets_us: HashMap::new(),
                segments: HashSet::new(),
                latest_segment_start_us: None,
            }),
            commit_gate: Arc::new(RwLock::new(())),
        }
    }

    pub fn current_epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub async fn current_context(&self) -> Option<RunContext> {
        self.state.lock().await.context
    }

    pub async fn captured_duration_us(&self) -> u64 {
        self.state.lock().await.captured_duration_us
    }

    pub async fn start(
        &self,
        direction: Option<&str>,
        translator: &mut dyn RunningTranslator,
        sender: tokio::sync::mpsc::Sender<crate::translator::TranslatorSignal>,
    ) -> Result<RunContext> {
        let context = self.begin().await;
        translator
            .reattach(
                self.session_id,
                context.epoch,
                context.source_generation,
                sender,
            )
            .await?;
        if let Some(direction) = direction {
            translator
                .set_direction(direction, context.source_generation)
                .await?;
        }
        Ok(context)
    }

    pub async fn adopt(
        &self,
        translator: &mut dyn RunningTranslator,
        sender: tokio::sync::mpsc::Sender<crate::translator::TranslatorSignal>,
    ) -> Result<()> {
        let epoch = self.current_epoch();
        let source_generation = self.reserve_generation().await;
        translator
            .reattach(self.session_id, epoch, source_generation, sender)
            .await
    }

    pub async fn begin(&self) -> RunContext {
        let _guard = Arc::clone(&self.commit_gate).write_owned().await;
        let epoch = self.epoch.fetch_add(1, Ordering::AcqRel) + 1;
        let mut state = self.state.lock().await;
        state.next_source_generation = state.next_source_generation.saturating_add(1);
        let context = RunContext {
            session_id: self.session_id,
            run_id: Uuid::new_v4(),
            epoch,
            source_generation: state.next_source_generation,
        };
        let offset = state.captured_duration_us;
        state.phase = RunPhase::Candidate;
        state.context = Some(context);
        state.generation_offsets_us.clear();
        state
            .generation_offsets_us
            .insert((epoch, context.source_generation), offset);
        state.segments.clear();
        state.latest_segment_start_us = None;
        context
    }

    pub async fn activate(&self, context: RunContext) -> Result<()> {
        let mut state = self.state.lock().await;
        if state.phase != RunPhase::Candidate || state.context != Some(context) {
            return Err(CoreError::InvalidState(
                "capture run candidate is no longer current".into(),
            ));
        }
        state.phase = RunPhase::Active;
        Ok(())
    }

    pub async fn reserve_generation(&self) -> u64 {
        let mut state = self.state.lock().await;
        state.next_source_generation = state.next_source_generation.saturating_add(1);
        state.next_source_generation
    }

    pub async fn commit(
        &self,
        context: RunContext,
    ) -> std::result::Result<RunCommit, StaleRunContext> {
        let guard = Arc::clone(&self.commit_gate).read_owned().await;
        let state = self.state.lock().await;
        if matches!(state.phase, RunPhase::Active | RunPhase::Draining)
            && state.context == Some(context)
        {
            Ok(RunCommit { _guard: guard })
        } else {
            Err(StaleRunContext)
        }
    }

    async fn seal_source(&self, expected: RunContext) -> Result<SourceTransition> {
        let guard = Arc::clone(&self.commit_gate).write_owned().await;
        let mut state = self.state.lock().await;
        if !matches!(state.phase, RunPhase::Active | RunPhase::Draining)
            || state.context != Some(expected)
        {
            return Err(CoreError::InvalidState(
                "capture run source is no longer current".into(),
            ));
        }
        state.next_source_generation = state.next_source_generation.saturating_add(1);
        let next = RunContext {
            source_generation: state.next_source_generation,
            ..expected
        };
        let transition = SourceTransition {
            previous: expected,
            next,
            resume_phase: state.phase,
            offset_us: state.captured_duration_us,
            _guard: guard,
        };
        state.phase = RunPhase::Sealing;
        Ok(transition)
    }

    async fn publish_source(&self, transition: SourceTransition) -> RunContext {
        let mut state = self.state.lock().await;
        debug_assert_eq!(state.phase, RunPhase::Sealing);
        debug_assert_eq!(state.context, Some(transition.previous));
        state.context = Some(transition.next);
        state.phase = transition.resume_phase;
        state.generation_offsets_us.clear();
        state.generation_offsets_us.insert(
            (transition.next.epoch, transition.next.source_generation),
            transition.offset_us,
        );
        transition.next
    }

    async fn abort_source(&self, transition: SourceTransition) {
        debug_assert_eq!(transition.previous.epoch, transition.next.epoch);
        drop(transition);
        self.invalidate().await;
    }

    async fn execute_source(
        &self,
        transition: SourceTransition,
        spec: TransitionSpec,
        resources: &mut RunResources<'_>,
    ) -> std::result::Result<RunContext, RunError> {
        let next = transition.next;
        let result = async {
            resources.hooks.flush_sealed_subtitle().await?;
            resources.hooks.reset_sealed_chunker().await?;
            if (spec.flush_speech || spec.voice.is_some())
                && let Some(output) = resources.output.as_deref_mut()
            {
                output.flush().await?;
                if let Some(voice) = spec.voice {
                    output.set_voice(voice).await?;
                }
            }
            if spec.flush_speech {
                resources.hooks.clear_sealed_playback().await?;
            }
            let translator = resources
                .translator
                .as_deref_mut()
                .ok_or_else(|| CoreError::InvalidState("translator missing".into()))?;
            if let Some(direction) = spec.direction {
                translator
                    .set_direction(&direction, next.source_generation)
                    .await?;
            } else {
                translator.reset_source(next.source_generation).await?;
            }
            Ok::<(), CoreError>(())
        }
        .await;
        if let Err(error) = result {
            self.abort_source(transition).await;
            return Err(RunError::Fatal(error));
        }
        Ok(self.publish_source(transition).await)
    }

    pub async fn reset_backlog(
        &self,
        expected: RunContext,
        flush_speech: bool,
        resources: &mut RunResources<'_>,
    ) -> std::result::Result<RunContext, RunError> {
        let transition = self
            .seal_source(expected)
            .await
            .map_err(RunError::Rejected)?;
        self.execute_source(
            transition,
            TransitionSpec {
                flush_speech,
                voice: None,
                direction: None,
            },
            resources,
        )
        .await
    }

    pub async fn set_direction(
        &self,
        running: bool,
        direction: &str,
        resources: &mut RunResources<'_>,
    ) -> std::result::Result<Option<RunContext>, RunError> {
        let intent = resources
            .hooks
            .persist_direction(direction)
            .await
            .map_err(RunError::Rejected)?;
        if !running {
            return Ok(None);
        }
        if !intent.changes_model_context {
            if let (Some(output), Some(voice)) = (resources.output.as_deref_mut(), intent.voice) {
                output.flush().await.map_err(RunError::Rejected)?;
                output.set_voice(voice).await.map_err(RunError::Rejected)?;
            }
            return Ok(None);
        }
        let expected = self.current_context().await.ok_or_else(|| {
            RunError::Rejected(CoreError::InvalidState("capture run missing".into()))
        })?;
        let transition = self
            .seal_source(expected)
            .await
            .map_err(RunError::Rejected)?;
        self.execute_source(
            transition,
            TransitionSpec {
                flush_speech: true,
                voice: intent.voice,
                direction: Some(direction.to_string()),
            },
            resources,
        )
        .await
        .map(Some)
    }

    pub async fn begin_drain(&self, epoch: u64) -> bool {
        let mut state = self.state.lock().await;
        if state.phase != RunPhase::Active
            || state.context.is_none_or(|context| context.epoch != epoch)
        {
            return false;
        }
        state.phase = RunPhase::Draining;
        true
    }

    fn clear_run(state: &mut RunState) {
        state.phase = RunPhase::Idle;
        state.context = None;
        state.generation_offsets_us.clear();
        state.segments.clear();
        state.latest_segment_start_us = None;
    }

    pub async fn close(&self, epoch: u64) -> bool {
        let _guard = Arc::clone(&self.commit_gate).write_owned().await;
        let mut state = self.state.lock().await;
        if state.context.is_none_or(|context| context.epoch != epoch) {
            return false;
        }
        Self::clear_run(&mut state);
        drop(state);
        self.epoch.fetch_add(1, Ordering::AcqRel);
        true
    }

    pub async fn invalidate(&self) {
        let _guard = Arc::clone(&self.commit_gate).write_owned().await;
        let mut state = self.state.lock().await;
        Self::clear_run(&mut state);
        drop(state);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub async fn context_is_current(&self, context: RunContext) -> bool {
        let state = self.state.lock().await;
        matches!(state.phase, RunPhase::Active | RunPhase::Draining)
            && state.context.is_some_and(|current| {
                current.run_id == context.run_id && current.epoch == context.epoch
            })
    }

    pub async fn source_reset_is_current(&self, epoch: u64, source_generation: u64) -> bool {
        let state = self.state.lock().await;
        matches!(state.phase, RunPhase::Active | RunPhase::Draining)
            && state.context.is_some_and(|context| {
                context.epoch == epoch && context.source_generation == source_generation
            })
    }

    /// Accepts a frame and advances the authoritative captured-media cursor.
    /// Returns the projected cumulative duration for Session metrics.
    pub async fn accept_audio(
        &self,
        frame: &AudioFrame,
    ) -> std::result::Result<AudioAdmission, AudioRejection> {
        let mut state = self.state.lock().await;
        if state.phase != RunPhase::Active {
            return Err(AudioRejection::Stale);
        }
        let Some(context) = state.context else {
            return Err(AudioRejection::Stale);
        };
        if frame.epoch < context.epoch {
            return Err(AudioRejection::Stale);
        }
        if frame.epoch > context.epoch {
            return Err(AudioRejection::Contract(CoreError::InvalidConfig(format!(
                "audio frame uses future epoch {} instead of {}",
                frame.epoch, context.epoch
            ))));
        }
        if frame.session_id != self.session_id {
            return Err(AudioRejection::Contract(CoreError::InvalidConfig(format!(
                "audio frame belongs to session {} instead of {}",
                frame.session_id, self.session_id
            ))));
        }
        state.captured_duration_us = state
            .captured_duration_us
            .saturating_add(frame.duration_us as u64);
        Ok(AudioAdmission {
            captured_duration_us: state.captured_duration_us,
            context,
        })
    }

    pub fn validate_translation(event: &TranslationEvent) -> Result<()> {
        let (Some(start_ns), Some(end_ns)) = (event.source_start_ns, event.source_end_ns) else {
            return Err(CoreError::Translator(format!(
                "segment {} is missing source timing",
                event.segment_id
            )));
        };
        if start_ns < 0 || end_ns < start_ns {
            return Err(CoreError::Translator(format!(
                "segment {} has invalid source timing [{start_ns}, {end_ns})",
                event.segment_id
            )));
        }
        Ok(())
    }

    pub async fn accept_translation(
        &self,
        mut event: TranslationEvent,
    ) -> std::result::Result<TranslationAdmission, TranslationRejection> {
        let mut state = self.state.lock().await;
        let Some(context) = state.context else {
            return Err(TranslationRejection::Stale);
        };
        if !matches!(state.phase, RunPhase::Active | RunPhase::Draining) {
            return Err(TranslationRejection::Stale);
        }
        if event.epoch < context.epoch {
            return Err(TranslationRejection::Stale);
        }
        if event.epoch > context.epoch {
            return Err(TranslationRejection::Contract(CoreError::Translator(
                format!(
                    "segment {} uses future epoch {} instead of {}",
                    event.segment_id, event.epoch, context.epoch
                ),
            )));
        }
        if event.session_id != self.session_id {
            return Err(TranslationRejection::Contract(CoreError::Translator(
                format!(
                    "segment {} belongs to session {} instead of {}",
                    event.segment_id, event.session_id, self.session_id
                ),
            )));
        }
        if event.source_generation < context.source_generation {
            return Err(TranslationRejection::Stale);
        }
        if event.source_generation != context.source_generation {
            return Err(TranslationRejection::Contract(CoreError::Translator(
                format!(
                    "segment {} uses unregistered source generation {}",
                    event.segment_id, event.source_generation
                ),
            )));
        }
        Self::validate_translation(&event).map_err(TranslationRejection::Contract)?;
        let Some(offset_us) = state
            .generation_offsets_us
            .get(&(event.epoch, event.source_generation))
            .copied()
        else {
            return Err(TranslationRejection::Contract(CoreError::Translator(
                "source generation has no registered timeline origin".into(),
            )));
        };
        let local_id = event.segment_id.clone();
        let segment_key = (event.source_generation, local_id.clone());
        let start_ns = event.source_start_ns.unwrap_or_default();
        let end_ns = event.source_end_ns.unwrap_or_default();
        let offset_ns = offset_us
            .checked_mul(1_000)
            .filter(|offset| *offset <= i64::MAX as u64)
            .ok_or_else(|| {
                TranslationRejection::Contract(CoreError::Translator(
                    "source timeline offset exceeds the API range".into(),
                ))
            })? as i64;
        let absolute_start_ns = start_ns.checked_add(offset_ns).ok_or_else(|| {
            TranslationRejection::Contract(CoreError::Translator(
                "source segment start exceeds the API range".into(),
            ))
        })?;
        let absolute_end_ns = end_ns.checked_add(offset_ns).ok_or_else(|| {
            TranslationRejection::Contract(CoreError::Translator(
                "source segment end exceeds the API range".into(),
            ))
        })?;
        let absolute_start_us = absolute_start_ns as u64 / 1_000;
        if !state.segments.contains(&segment_key)
            && state
                .latest_segment_start_us
                .is_some_and(|latest| absolute_start_us < latest)
        {
            return Err(TranslationRejection::Contract(CoreError::Translator(
                format!("segment {local_id} moves backwards on the source timeline"),
            )));
        }
        state.segments.insert(segment_key);
        state.latest_segment_start_us = Some(
            state
                .latest_segment_start_us
                .unwrap_or(0)
                .max(absolute_start_us),
        );
        event.segment_id = format!(
            "run-{}-source-{}-{local_id}",
            context.run_id, event.source_generation
        );
        event.source_start_ns = Some(absolute_start_ns);
        event.source_end_ns = Some(absolute_end_ns);
        Ok(TranslationAdmission { event, context })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simulmt_api::{AudioFormat, TranslationEventType};
    use std::sync::Arc;

    fn audio(session_id: Uuid, epoch: u64, duration_us: u32) -> AudioFrame {
        AudioFrame {
            session_id,
            epoch,
            sequence: 0,
            source_id: "test".into(),
            format: AudioFormat::default(),
            payload: Vec::new(),
            source_pts_ns: None,
            capture_mono_ns: 0,
            ingress_mono_ns: 0,
            duration_us,
            discontinuity: false,
        }
    }

    fn translation(context: RunContext, source_generation: u64) -> TranslationEvent {
        TranslationEvent {
            session_id: context.session_id,
            epoch: context.epoch,
            source_generation,
            segment_id: "local-0".into(),
            revision: 0,
            event_type: TranslationEventType::Append,
            source_text: "source".into(),
            translated_text: "target".into(),
            source_start_ns: Some(0),
            source_end_ns: Some(100_000_000),
            generation_started_ns: 0,
            generation_finished_ns: 0,
            generation_duration_us: 0,
            speakable: false,
        }
    }

    #[tokio::test]
    async fn future_epoch_is_a_contract_error_instead_of_stale_data() {
        let session_id = Uuid::new_v4();
        let timeline = CaptureRun::new(session_id, 0);
        let context = timeline.begin().await;
        timeline.activate(context).await.unwrap();
        assert!(matches!(
            timeline
                .accept_audio(&audio(session_id, context.epoch + 1, 100_000))
                .await,
            Err(AudioRejection::Contract(_))
        ));
        let mut event = translation(context, context.source_generation);
        event.epoch = context.epoch + 1;
        assert!(matches!(
            timeline.accept_translation(event).await,
            Err(TranslationRejection::Contract(_))
        ));
    }

    #[tokio::test]
    async fn wrong_session_audio_in_current_epoch_is_a_contract_error() {
        let timeline = CaptureRun::new(Uuid::new_v4(), 0);
        let context = timeline.begin().await;
        timeline.activate(context).await.unwrap();
        let event = audio(Uuid::new_v4(), context.epoch, 100_000);
        assert!(matches!(
            timeline.accept_audio(&event).await,
            Err(AudioRejection::Contract(_))
        ));
    }

    #[tokio::test]
    async fn wrong_session_in_current_epoch_is_a_contract_error() {
        let timeline = CaptureRun::new(Uuid::new_v4(), 0);
        let context = timeline.begin().await;
        timeline.activate(context).await.unwrap();
        let mut event = translation(context, context.source_generation);
        event.session_id = Uuid::new_v4();
        assert!(matches!(
            timeline.accept_translation(event).await,
            Err(TranslationRejection::Contract(_))
        ));
    }

    #[derive(Default)]
    struct TestTranslator {
        events: Arc<std::sync::Mutex<Vec<String>>>,
        fail_direction: bool,
    }

    #[async_trait::async_trait]
    impl crate::translator::RunningTranslator for TestTranslator {
        async fn push_audio(&mut self, _frame: AudioFrame) -> Result<()> {
            Ok(())
        }
        async fn recover(&mut self) -> Result<()> {
            Ok(())
        }
        async fn reset_source(&mut self, _source_generation: u64) -> Result<()> {
            Ok(())
        }
        async fn reattach(
            &mut self,
            _session_id: Uuid,
            _epoch: u64,
            _source_generation: u64,
            _sender: tokio::sync::mpsc::Sender<crate::translator::TranslatorSignal>,
        ) -> Result<()> {
            Ok(())
        }
        async fn set_direction(&mut self, direction: &str, source_generation: u64) -> Result<()> {
            self.events
                .lock()
                .unwrap()
                .push(format!("model:{direction}:{source_generation}"));
            if self.fail_direction {
                return Err(CoreError::Translator("injected direction failure".into()));
            }
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct TestHooks {
        flushes: AtomicU64,
        events: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl RunHooks for TestHooks {
        async fn persist_direction(&self, direction: &str) -> Result<DirectionIntent> {
            self.events
                .lock()
                .unwrap()
                .push(format!("persist:{direction}"));
            Ok(DirectionIntent {
                changes_model_context: true,
                voice: None,
            })
        }

        async fn flush_sealed_subtitle(&self) -> Result<()> {
            self.flushes.fetch_add(1, Ordering::AcqRel);
            self.events.lock().unwrap().push("flush".into());
            Ok(())
        }

        async fn reset_sealed_chunker(&self) -> Result<()> {
            Ok(())
        }

        async fn clear_sealed_playback(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn source_transition_seals_commits_before_flushing() {
        let session_id = Uuid::new_v4();
        let run = Arc::new(CaptureRun::new(session_id, 0));
        let initial = run.begin().await;
        run.activate(initial).await.unwrap();
        run.accept_audio(&audio(session_id, initial.epoch, 2_000_000))
            .await
            .unwrap();
        let commit = run.commit(initial).await.unwrap();

        let transitioning = Arc::clone(&run);
        let task = tokio::spawn(async move {
            let mut translator = TestTranslator::default();
            let hooks = TestHooks::default();
            let mut resources = RunResources {
                translator: Some(&mut translator),
                output: None,
                hooks: &hooks,
            };
            let reset = transitioning
                .reset_backlog(initial, false, &mut resources)
                .await
                .unwrap();
            (reset, hooks.flushes.load(Ordering::Acquire))
        });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());

        drop(commit);
        let (reset, flushes) = task.await.unwrap();
        assert_eq!(flushes, 1);
        assert!(run.commit(initial).await.is_err());
        let accepted = run
            .accept_translation(translation(reset, reset.source_generation))
            .await
            .unwrap();
        assert_eq!(accepted.event.source_start_ns, Some(2_000_000_000));
    }

    #[tokio::test]
    async fn direction_change_persists_then_seals_and_binds_the_live_edge() {
        let session_id = Uuid::new_v4();
        let run = CaptureRun::new(session_id, 0);
        let initial = run.begin().await;
        run.activate(initial).await.unwrap();
        run.accept_audio(&audio(session_id, initial.epoch, 2_000_000))
            .await
            .unwrap();
        let mut translator = TestTranslator::default();
        let hooks = TestHooks::default();
        let mut resources = RunResources {
            translator: Some(&mut translator),
            output: None,
            hooks: &hooks,
        };

        let next = run
            .set_direction(true, "zh-en", &mut resources)
            .await
            .unwrap()
            .expect("running Hy direction change must switch generation");
        assert_eq!(next.source_generation, initial.source_generation + 1);
        assert_eq!(
            *translator.events.lock().unwrap(),
            vec![format!("model:zh-en:{}", next.source_generation)]
        );
        assert_eq!(
            *hooks.events.lock().unwrap(),
            vec!["persist:zh-en".to_string(), "flush".to_string()]
        );
        let accepted = run
            .accept_translation(translation(next, next.source_generation))
            .await
            .unwrap();
        assert_eq!(accepted.event.source_start_ns, Some(2_000_000_000));
        assert!(run.commit(initial).await.is_err());
    }

    #[tokio::test]
    async fn sealed_direction_failure_invalidates_the_run() {
        let session_id = Uuid::new_v4();
        let run = CaptureRun::new(session_id, 0);
        let initial = run.begin().await;
        run.activate(initial).await.unwrap();
        let mut translator = TestTranslator {
            fail_direction: true,
            ..TestTranslator::default()
        };
        let hooks = TestHooks::default();
        let mut resources = RunResources {
            translator: Some(&mut translator),
            output: None,
            hooks: &hooks,
        };

        assert!(matches!(
            run.set_direction(true, "zh-en", &mut resources).await,
            Err(RunError::Fatal(_))
        ));
        assert_eq!(run.current_context().await, None);
        assert!(run.commit(initial).await.is_err());
    }

    #[tokio::test]
    async fn close_waits_for_the_active_commit_capability() {
        let run = Arc::new(CaptureRun::new(Uuid::new_v4(), 0));
        let context = run.begin().await;
        run.activate(context).await.unwrap();
        let commit = run.commit(context).await.unwrap();
        let closing = Arc::clone(&run);
        let task = tokio::spawn(async move { closing.close(context.epoch).await });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        drop(commit);
        assert!(task.await.unwrap());
        assert!(run.commit(context).await.is_err());
    }

    #[tokio::test]
    async fn start_applies_committed_direction_with_the_candidate_generation() {
        let run = CaptureRun::new(Uuid::new_v4(), 0);
        let mut translator = TestTranslator::default();
        let (sender, _receiver) = tokio::sync::mpsc::channel(8);
        let candidate = run
            .start(Some("zh-en"), &mut translator, sender)
            .await
            .unwrap();

        assert!(run.commit(candidate).await.is_err());
        assert_eq!(
            *translator.events.lock().unwrap(),
            vec![format!("model:zh-en:{}", candidate.source_generation)]
        );
        run.activate(candidate).await.unwrap();
        assert!(run.commit(candidate).await.is_ok());
    }
}
