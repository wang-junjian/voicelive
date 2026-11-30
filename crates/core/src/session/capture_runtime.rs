use crate::error::{CoreError, Result};
use crate::lifecycle::Operation;
use crate::output::{OutputPaths, OutputRunner, OutputSignal, PlaybackControl, SpeechSegment};
use crate::run::{CaptureRun, RunContext, RunError, RunResources};
use crate::source::{RunningSource, SourceEvent, SourceStartOptions, start_source};
use crate::translator::{RunningTranslator, TranslatorSignal};
use simulmt_api::{AudioFrame, PipelineConfig, PlaybackPolicy};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const PENDING_SPEECH_LIMIT: usize = 32;

#[derive(Clone, Default)]
pub(super) struct SpeechRecoveryQueue {
    inner: Arc<Mutex<VecDeque<SpeechSegment>>>,
}

impl SpeechRecoveryQueue {
    pub(super) async fn clear(&self) {
        self.inner.lock().await.clear();
    }
}

async fn stop_resource(
    operation: impl std::future::Future<Output = Result<()>>,
    timeout_message: &'static str,
) -> Option<String> {
    match tokio::time::timeout(super::RESOURCE_STOP_TIMEOUT, operation).await {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(error.to_string()),
        Err(_) => Some(timeout_message.into()),
    }
}

/// Owns capture resources and recovery buffering for one resident model attachment.
/// Session lends the run, playback facts and deployment paths without transferring
/// ownership of public state, metrics or event publication.
#[derive(Default)]
pub(super) struct CaptureRuntime {
    translator: Option<Box<dyn RunningTranslator>>,
    output: Option<Box<dyn PlaybackControl>>,
    source: Option<Box<dyn RunningSource>>,
    translator_task: Option<JoinHandle<()>>,
    output_task: Option<JoinHandle<()>>,
    source_task: Option<JoinHandle<()>>,
    pending_speech: SpeechRecoveryQueue,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SpeechSubmission {
    Submitted,
    Buffered,
    Dropped,
}

#[derive(Debug)]
pub(super) struct CaptureRuntimeError {
    pub(super) fault_code: Option<&'static str>,
    pub(super) error: CoreError,
}

impl CaptureRuntimeError {
    fn new(fault_code: &'static str, error: CoreError) -> Self {
        Self {
            fault_code: Some(fault_code),
            error,
        }
    }

    fn without_fault(error: CoreError) -> Self {
        Self {
            fault_code: None,
            error,
        }
    }
}

pub(super) struct PendingCaptureStart {
    pub(super) run_context: RunContext,
    translator_receiver: mpsc::Receiver<TranslatorSignal>,
    output_receiver: mpsc::Receiver<OutputSignal>,
    source_receiver: mpsc::Receiver<SourceEvent>,
    queue_policy: simulmt_api::QueuePolicy,
}

impl PendingCaptureStart {
    pub(super) fn spawn_tasks(
        self,
        runtime: &mut CaptureRuntime,
        session: &Arc<super::Session>,
        operation: &Operation<'_>,
    ) {
        runtime.translator_task = Some(tokio::spawn(super::forward_translator(
            Arc::downgrade(session),
            self.translator_receiver,
            Some(self.run_context),
            CancellationToken::new(),
        )));
        runtime.output_task = Some(tokio::spawn(super::forward_output(
            Arc::downgrade(session),
            self.output_receiver,
            Some(self.run_context),
            operation.token(),
        )));
        runtime.source_task = Some(tokio::spawn(super::forward_source(
            Arc::downgrade(session),
            self.source_receiver,
            Some(self.run_context),
            self.queue_policy,
            operation.token(),
        )));
    }
}

impl CaptureRuntime {
    #[cfg(test)]
    pub(super) fn new(translator: Box<dyn RunningTranslator>) -> Self {
        Self {
            translator: Some(translator),
            ..Self::default()
        }
    }

    pub(super) fn with_recovery_queue(
        translator: Box<dyn RunningTranslator>,
        pending_speech: SpeechRecoveryQueue,
    ) -> Self {
        Self {
            translator: Some(translator),
            pending_speech,
            ..Self::default()
        }
    }

    pub(super) async fn start(
        &mut self,
        session: &Arc<super::Session>,
        operation: &Operation<'_>,
        config: PipelineConfig,
    ) -> std::result::Result<PendingCaptureStart, CaptureRuntimeError> {
        self.pending_speech.inner.lock().await.clear();
        let old_translator_task = self.translator_task.take();
        if let Some(task) = old_translator_task {
            task.abort();
            let _ = task.await;
        }
        let first_speech_token = session
            .playback
            .next_token()
            .await
            .map_err(|error| CaptureRuntimeError::new("speech_storage", error))?;
        let (translator_sender, translator_receiver) = mpsc::channel(256);
        let direction = match &config.translator {
            simulmt_api::TranslatorConfig::HySimulmt { direction, .. } => Some(direction.as_str()),
            simulmt_api::TranslatorConfig::Mock => None,
        };
        let run_context = operation
            .run_with_timeout(
                super::LIFECYCLE_IO_TIMEOUT,
                "resetting the translator for a new run",
                async {
                    let translator = self
                        .translator
                        .as_mut()
                        .ok_or_else(|| CoreError::InvalidState("translator missing".into()))?;
                    session
                        .run
                        .start(direction, &mut **translator, translator_sender)
                        .await
                },
            )
            .await
            .map_err(|error| CaptureRuntimeError::new("model_reset", error))?;
        let epoch = run_context.epoch;
        let (output_sender, output_receiver) = mpsc::channel(256);
        let output = operation
            .run_with_timeout(
                super::LIFECYCLE_IO_TIMEOUT,
                "starting the output process",
                OutputRunner::start(
                    &config.output,
                    OutputPaths {
                        player_path: &session.options.deployment.player_path,
                        cache_dir: &session.options.cache_dir(),
                    },
                    config.playback,
                    session.id,
                    epoch,
                    first_speech_token,
                    output_sender,
                ),
            )
            .await
            .map_err(|error| CaptureRuntimeError::new("output_unavailable", error))?;
        let playback_pid = output.playback_pid();
        self.output = Some(output);
        let (source_sender, source_receiver) = mpsc::channel(config.queue.max_frames.max(2));
        let source = match operation
            .run_with_timeout(
                super::LIFECYCLE_IO_TIMEOUT,
                "starting the audio source",
                start_source(
                    &config.source,
                    &SourceStartOptions {
                        audio_host: session.options.audio_host.clone(),
                        playback_pid,
                    },
                    session.id,
                    epoch,
                    source_sender,
                ),
            )
            .await
        {
            Ok(source) => source,
            Err(error) => {
                if let Some(mut output) = self.output.take() {
                    let _ = stop_resource(output.stop(), "output stop timed out").await;
                }
                return Err(CaptureRuntimeError::new("source_unavailable", error));
            }
        };
        self.source = Some(source);
        Ok(PendingCaptureStart {
            run_context,
            translator_receiver,
            output_receiver,
            source_receiver,
            queue_policy: config.queue,
        })
    }

    pub(super) fn spawn_translator_task(
        &mut self,
        session: &Arc<super::Session>,
        receiver: mpsc::Receiver<TranslatorSignal>,
        run_context: Option<RunContext>,
        cancellation: CancellationToken,
    ) {
        self.translator_task = Some(tokio::spawn(super::forward_translator(
            Arc::downgrade(session),
            receiver,
            run_context,
            cancellation,
        )));
    }

    pub(super) async fn detach_translator(&mut self) -> Option<Box<dyn RunningTranslator>> {
        let task = self.translator_task.take();
        let translator = self.translator.take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        translator
    }

    pub(super) fn has_translator(&self) -> bool {
        self.translator.is_some()
    }

    #[cfg(test)]
    pub(super) fn has_capture_resources(&self) -> bool {
        self.source.is_some() || self.output.is_some()
    }

    pub(super) async fn recover_model(&mut self) -> Result<()> {
        self.translator
            .as_mut()
            .ok_or_else(|| CoreError::InvalidState("translator missing".into()))?
            .recover()
            .await
    }

    pub(super) async fn set_playback_policy(&mut self, policy: PlaybackPolicy) -> Result<()> {
        if let Some(output) = self.output.as_mut() {
            output.set_playback_policy(policy).await?;
        }
        Ok(())
    }

    pub(super) async fn finish_output(&mut self, cancellation: &CancellationToken) -> Result<()> {
        let Some(output) = self.output.as_mut() else {
            return Ok(());
        };
        tokio::select! {
            _ = cancellation.cancelled() => Err(CoreError::InvalidState("output finish was cancelled".into())),
            result = output.finish() => result,
        }
    }

    pub(super) async fn push_audio(
        &mut self,
        frame: AudioFrame,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let Some(translator) = self.translator.as_mut() else {
            return Err(CoreError::InvalidState("translator unavailable".into()));
        };
        tokio::select! {
            _ = cancellation.cancelled() => Err(CoreError::InvalidState("model write was cancelled".into())),
            result = translator.push_audio(frame) => result,
        }
    }

    pub(super) async fn set_direction(
        runtime: Option<&mut Self>,
        session: &Arc<super::Session>,
        running: bool,
        direction: &str,
    ) -> std::result::Result<Option<RunContext>, RunError> {
        let (translator, output) = match runtime {
            Some(runtime) => (
                runtime
                    .translator
                    .as_mut()
                    .map(|translator| &mut **translator as &mut dyn RunningTranslator),
                runtime
                    .output
                    .as_mut()
                    .map(|output| &mut **output as &mut dyn PlaybackControl),
            ),
            None => (None, None),
        };
        let mut resources = RunResources {
            translator,
            output,
            hooks: session.as_ref(),
        };
        session
            .run
            .set_direction(running, direction, &mut resources)
            .await
    }

    pub(super) async fn reset_backlog(
        &mut self,
        session: &Arc<super::Session>,
        expected: RunContext,
        flush_speech: bool,
    ) -> std::result::Result<RunContext, RunError> {
        let mut resources = RunResources {
            translator: self
                .translator
                .as_mut()
                .map(|translator| &mut **translator as &mut dyn RunningTranslator),
            output: self
                .output
                .as_mut()
                .map(|output| &mut **output as &mut dyn PlaybackControl),
            hooks: session.as_ref(),
        };
        session
            .run
            .reset_backlog(expected, flush_speech, &mut resources)
            .await
    }

    pub(super) async fn recover_output(
        runtime: &Mutex<Option<Self>>,
        session: &Arc<super::Session>,
        operation: &Operation<'_>,
        config: PipelineConfig,
        run_context: RunContext,
    ) -> std::result::Result<(), CaptureRuntimeError> {
        let epoch = run_context.epoch;
        let (mut old_source, mut old_output, source_task, output_task) = {
            let mut guard = runtime.lock().await;
            let Some(runtime) = guard.as_mut() else {
                return Ok(());
            };
            (
                runtime.source.take(),
                runtime.output.take(),
                runtime.source_task.take(),
                runtime.output_task.take(),
            )
        };
        for task in [source_task, output_task].into_iter().flatten() {
            task.abort();
            let _ = task.await;
        }
        if let Some(source) = old_source.as_mut() {
            let _ = stop_resource(source.stop(), "audio source stop timed out").await;
        }
        if let Some(output) = old_output.as_mut() {
            let _ = stop_resource(output.stop(), "output stop timed out").await;
        }
        session
            .playback
            .recover()
            .await
            .map_err(|error| CaptureRuntimeError::new("speech_storage", error))?;
        session.playback.clear().await;
        {
            let mut metrics = session.metrics.lock().await;
            metrics.playback_pending = 0;
            metrics.tts_queue_depth = 0;
        }

        let first_speech_token = session
            .playback
            .next_token()
            .await
            .map_err(|error| CaptureRuntimeError::new("speech_storage", error))?;
        let (output_sender, output_receiver) = tokio::sync::mpsc::channel(256);
        let mut output = operation
            .run_with_timeout(
                super::LIFECYCLE_IO_TIMEOUT,
                "restarting the output process",
                OutputRunner::start(
                    &config.output,
                    OutputPaths {
                        player_path: &session.options.deployment.player_path,
                        cache_dir: &session.options.cache_dir(),
                    },
                    config.playback,
                    session.id,
                    epoch,
                    first_speech_token,
                    output_sender,
                ),
            )
            .await
            .map_err(|error| CaptureRuntimeError::new("output_recovery", error))?;
        let playback_pid = output.playback_pid();
        let (source_sender, source_receiver) =
            tokio::sync::mpsc::channel(config.queue.max_frames.max(2));
        let mut source = match operation
            .run_with_timeout(
                super::LIFECYCLE_IO_TIMEOUT,
                "restarting the audio source",
                start_source(
                    &config.source,
                    &SourceStartOptions {
                        audio_host: session.options.audio_host.clone(),
                        playback_pid,
                    },
                    session.id,
                    epoch,
                    source_sender,
                ),
            )
            .await
        {
            Ok(source) => source,
            Err(error) => {
                let _ = stop_resource(output.stop(), "output stop timed out").await;
                return Err(CaptureRuntimeError::new("source_recovery", error));
            }
        };
        if operation.is_cancelled()
            || session.run.current_epoch() != epoch
            || session.run.current_context().await != Some(run_context)
        {
            let _ = stop_resource(source.stop(), "audio source stop timed out").await;
            let _ = stop_resource(output.stop(), "output stop timed out").await;
            return Err(CaptureRuntimeError::without_fault(CoreError::InvalidState(
                "output recovery was cancelled before commit".into(),
            )));
        }
        let output_task = tokio::spawn(super::forward_output(
            Arc::downgrade(session),
            output_receiver,
            Some(run_context),
            operation.token(),
        ));
        let source_task = tokio::spawn(super::forward_source(
            Arc::downgrade(session),
            source_receiver,
            Some(run_context),
            config.queue,
            operation.token(),
        ));
        {
            let mut guard = runtime.lock().await;
            if let Some(runtime) = guard.as_mut() {
                runtime.output = Some(output);
                runtime.source = Some(source);
                runtime.output_task = Some(output_task);
                runtime.source_task = Some(source_task);
            } else {
                output_task.abort();
                source_task.abort();
                drop(guard);
                let _ = stop_resource(source.stop(), "audio source stop timed out").await;
                let _ = stop_resource(output.stop(), "output stop timed out").await;
                return Err(CaptureRuntimeError::without_fault(CoreError::InvalidState(
                    "output recovery found no active runtime".into(),
                )));
            }
        }
        if let Err(error) = Self::flush_pending_speech(runtime, &session.run, operation).await {
            let mut guard = runtime.lock().await;
            if let Some(runtime) = guard.as_mut() {
                let _ = runtime.stop_capture().await;
            }
            return Err(CaptureRuntimeError::new("tts_recovery", error));
        }
        Ok(())
    }

    pub(super) async fn flush_pending_speech(
        runtime: &Mutex<Option<Self>>,
        run: &CaptureRun,
        operation: &Operation<'_>,
    ) -> Result<()> {
        loop {
            let speech = {
                let guard = runtime.lock().await;
                match guard.as_ref() {
                    Some(runtime) => runtime.pending_speech.inner.lock().await.pop_front(),
                    None => None,
                }
            };
            let Some(speech) = speech else {
                return Ok(());
            };
            let origin = speech.origin;
            let cancellation = operation.token();
            let mut guard = runtime.lock().await;
            let _commit = match run.commit(origin).await {
                Ok(commit) => commit,
                Err(_) => {
                    drop(guard);
                    continue;
                }
            };
            let result = match guard.as_mut().and_then(|runtime| runtime.output.as_mut()) {
                Some(output) => {
                    tokio::select! {
                        _ = cancellation.cancelled() => {
                            Err(crate::error::CoreError::InvalidState("speech recovery was cancelled".into()))
                        }
                        result = output.submit(speech.clone()) => result,
                    }
                }
                None => Err(crate::error::CoreError::InvalidState(
                    "recovered output is unavailable".into(),
                )),
            };
            drop(guard);
            if let Err(error) = result {
                let guard = runtime.lock().await;
                if let Some(runtime) = guard.as_ref() {
                    runtime.pending_speech.inner.lock().await.push_front(speech);
                }
                drop(guard);
                return Err(error);
            }
        }
    }

    pub(super) async fn submit_speech(
        &mut self,
        speech: SpeechSegment,
        cancellation: &CancellationToken,
    ) -> Result<SpeechSubmission> {
        if let Some(output) = self.output.as_mut() {
            tokio::select! {
                _ = cancellation.cancelled() => {
                    Err(crate::error::CoreError::InvalidState("speech submission was cancelled".into()))
                }
                result = output.submit(speech) => result.map(|()| SpeechSubmission::Submitted),
            }
        } else {
            let mut pending = self.pending_speech.inner.lock().await;
            if pending.len() >= PENDING_SPEECH_LIMIT {
                Ok(SpeechSubmission::Dropped)
            } else {
                pending.push_back(speech);
                Ok(SpeechSubmission::Buffered)
            }
        }
    }

    pub(super) async fn stop_capture(&mut self) -> Result<bool> {
        let has_translator = self.translator.is_some();
        for task in [self.source_task.take(), self.output_task.take()]
            .into_iter()
            .flatten()
        {
            task.abort();
            let _ = task.await;
        }
        let mut cleanup_error = None;
        if let Some(output) = self.output.as_mut() {
            cleanup_error = stop_resource(output.stop(), "output stop timed out").await;
        }
        if let Some(source) = self.source.as_mut()
            && let Some(message) = stop_resource(source.stop(), "audio source stop timed out").await
        {
            cleanup_error = Some(message);
        }
        self.source = None;
        self.output = None;
        self.pending_speech.inner.lock().await.clear();
        match cleanup_error {
            Some(message) => Err(crate::error::CoreError::Output(message)),
            None => Ok(has_translator),
        }
    }

    pub(super) async fn stop_all(&mut self) -> Result<()> {
        let mut cleanup_error = None;
        for task in [
            self.source_task.take(),
            self.output_task.take(),
            self.translator_task.take(),
        ]
        .into_iter()
        .flatten()
        {
            task.abort();
            let _ = task.await;
        }
        if let Some(source) = self.source.as_mut() {
            cleanup_error = stop_resource(source.stop(), "audio source stop timed out").await;
        }
        if let Some(output) = self.output.as_mut()
            && let Some(message) = stop_resource(output.stop(), "output stop timed out").await
        {
            cleanup_error = Some(message);
        }
        if let Some(translator) = self.translator.as_mut()
            && let Some(message) =
                stop_resource(translator.stop(), "translator stop timed out").await
        {
            cleanup_error = Some(message);
        }
        self.source = None;
        self.output = None;
        self.translator = None;
        self.pending_speech.inner.lock().await.clear();
        match cleanup_error {
            Some(message) => Err(crate::error::CoreError::Output(message)),
            None => Ok(()),
        }
    }

    #[cfg(test)]
    fn with_output(output: Box<dyn PlaybackControl>) -> Self {
        Self {
            output: Some(output),
            ..Self::default()
        }
    }

    #[cfg(test)]
    fn install_output(&mut self, output: Box<dyn PlaybackControl>) {
        self.output = Some(output);
    }

    #[cfg(test)]
    fn take_output(&mut self) -> Option<Box<dyn PlaybackControl>> {
        self.output.take()
    }

    #[cfg(test)]
    fn with_adapters(
        source: Box<dyn RunningSource>,
        output: Box<dyn PlaybackControl>,
        translator: Box<dyn RunningTranslator>,
    ) -> Self {
        Self {
            source: Some(source),
            output: Some(output),
            translator: Some(translator),
            ..CaptureRuntime::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;
    use crate::lifecycle::Lifecycle;
    use crate::run::RunContext;
    use crate::session::{CoreOptions, DeploymentConfig};
    use crate::translator::TranslatorSignal;
    use simulmt_api::{
        AudioFrame, OutputConfig, PlaybackPolicy, SourceConfig, TranslationEvent,
        TranslationEventType,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::mpsc;
    use uuid::Uuid;

    struct TestSource {
        stopped: Arc<AtomicBool>,
        fail_stop: bool,
    }

    #[async_trait::async_trait]
    impl RunningSource for TestSource {
        async fn stop(&mut self) -> Result<()> {
            self.stopped.store(true, Ordering::Release);
            if self.fail_stop {
                Err(CoreError::Source("injected source stop failure".into()))
            } else {
                Ok(())
            }
        }
    }

    struct TestOutput {
        stopped: Arc<AtomicBool>,
        submitted: Arc<AtomicBool>,
        fail_submit: bool,
        fail_finish: bool,
    }

    #[async_trait::async_trait]
    impl PlaybackControl for TestOutput {
        fn playback_pid(&self) -> Option<u32> {
            None
        }

        async fn submit(&mut self, _speech: SpeechSegment) -> Result<()> {
            if self.fail_submit {
                return Err(CoreError::Output("injected speech submit failure".into()));
            }
            self.submitted.store(true, Ordering::Release);
            Ok(())
        }

        async fn set_playback_policy(&mut self, _policy: PlaybackPolicy) -> Result<()> {
            Ok(())
        }

        async fn set_voice(&mut self, _voice: String) -> Result<()> {
            Ok(())
        }

        async fn finish(&mut self) -> Result<()> {
            if self.fail_finish {
                Err(CoreError::Output("injected output finish failure".into()))
            } else {
                Ok(())
            }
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
            self.stopped.store(true, Ordering::Release);
            Ok(())
        }
    }

    struct TestTranslator {
        stopped: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl RunningTranslator for TestTranslator {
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
            _sender: mpsc::Sender<TranslatorSignal>,
        ) -> Result<()> {
            Ok(())
        }

        async fn set_direction(&mut self, _direction: &str, _source_generation: u64) -> Result<()> {
            Ok(())
        }

        async fn stop(&mut self) -> Result<()> {
            self.stopped.store(true, Ordering::Release);
            Ok(())
        }
    }

    fn speech(index: u64) -> SpeechSegment {
        SpeechSegment {
            event: TranslationEvent {
                session_id: Uuid::nil(),
                epoch: 1,
                source_generation: 0,
                segment_id: format!("speech-{index}"),
                revision: 0,
                event_type: TranslationEventType::Append,
                source_text: "source".into(),
                translated_text: "译文".into(),
                source_start_ns: Some(0),
                source_end_ns: Some(100_000_000),
                generation_started_ns: 0,
                generation_finished_ns: 1,
                generation_duration_us: 1,
                speakable: true,
            },
            origin: RunContext {
                session_id: Uuid::nil(),
                run_id: Uuid::nil(),
                epoch: 1,
                source_generation: 0,
            },
        }
    }

    #[tokio::test]
    async fn output_start_failure_leaves_no_capture_resources() {
        let root = tempfile::tempdir().unwrap();
        let config = PipelineConfig {
            output: OutputConfig::MacosSystem {
                voice: None,
                speech_rate: None,
            },
            ..PipelineConfig::default()
        };
        let session = Arc::new(super::super::Session::new(
            config.clone(),
            CoreOptions {
                audio_host: "unused".into(),
                runtime_dir: root.path().to_string_lossy().into_owned(),
                instance_id: Uuid::nil(),
                deployment: DeploymentConfig {
                    player_path: root.path().join("missing-player"),
                    ..DeploymentConfig::default()
                },
            },
        ));
        let mut runtime = CaptureRuntime::new(Box::new(TestTranslator {
            stopped: Arc::new(AtomicBool::new(false)),
        }));
        let operation = session.lifecycle.begin().await;

        let error = match runtime.start(&session, &operation, config).await {
            Ok(_) => panic!("output start unexpectedly succeeded"),
            Err(error) => error,
        };

        assert_eq!(error.fault_code, Some("output_unavailable"));
        assert!(!runtime.has_capture_resources());
    }

    #[tokio::test]
    async fn source_start_failure_removes_the_new_output() {
        let root = tempfile::tempdir().unwrap();
        let config = PipelineConfig {
            source: SourceConfig::File {
                path: root
                    .path()
                    .join("missing.wav")
                    .to_string_lossy()
                    .into_owned(),
                realtime: false,
            },
            ..PipelineConfig::default()
        };
        let session = Arc::new(super::super::Session::new(
            config.clone(),
            CoreOptions {
                audio_host: "unused".into(),
                runtime_dir: root.path().to_string_lossy().into_owned(),
                instance_id: Uuid::nil(),
                deployment: DeploymentConfig::default(),
            },
        ));
        let mut runtime = CaptureRuntime::new(Box::new(TestTranslator {
            stopped: Arc::new(AtomicBool::new(false)),
        }));
        let operation = session.lifecycle.begin().await;

        let error = match runtime.start(&session, &operation, config).await {
            Ok(_) => panic!("source start unexpectedly succeeded"),
            Err(error) => error,
        };
        assert_eq!(error.fault_code, Some("source_unavailable"));
        let outcome = runtime
            .submit_speech(speech(0), &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(outcome, SpeechSubmission::Buffered);
    }

    #[tokio::test]
    async fn source_recovery_failure_removes_the_new_output() {
        let root = tempfile::tempdir().unwrap();
        let config = PipelineConfig {
            source: SourceConfig::File {
                path: root
                    .path()
                    .join("missing.wav")
                    .to_string_lossy()
                    .into_owned(),
                realtime: false,
            },
            ..PipelineConfig::default()
        };
        let session = Arc::new(super::super::Session::new(
            config.clone(),
            CoreOptions {
                audio_host: "unused".into(),
                runtime_dir: root.path().to_string_lossy().into_owned(),
                instance_id: Uuid::nil(),
                deployment: DeploymentConfig::default(),
            },
        ));
        let context = session.run.begin().await;
        session.run.activate(context).await.unwrap();
        let runtime = Mutex::new(Some(CaptureRuntime::new(Box::new(TestTranslator {
            stopped: Arc::new(AtomicBool::new(false)),
        }))));
        let operation = session.lifecycle.begin().await;

        let error = CaptureRuntime::recover_output(&runtime, &session, &operation, config, context)
            .await
            .unwrap_err();
        assert_eq!(error.fault_code, Some("source_recovery"));
        drop(operation);

        let mut guard = runtime.lock().await;
        let outcome = guard
            .as_mut()
            .unwrap()
            .submit_speech(speech(0), &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(outcome, SpeechSubmission::Buffered);
    }

    #[tokio::test]
    async fn recovery_token_failure_is_fatal_after_old_resources_stop() {
        let root = tempfile::tempdir().unwrap();
        let config = PipelineConfig::default();
        let session = Arc::new(super::super::Session::new(
            config.clone(),
            CoreOptions {
                audio_host: "unused".into(),
                runtime_dir: root.path().to_string_lossy().into_owned(),
                instance_id: Uuid::nil(),
                deployment: DeploymentConfig::default(),
            },
        ));
        let context = session.run.begin().await;
        session.run.activate(context).await.unwrap();
        let runtime = Mutex::new(Some(CaptureRuntime::new(Box::new(TestTranslator {
            stopped: Arc::new(AtomicBool::new(false)),
        }))));
        session.store.fail_token_reads();
        let operation = session.lifecycle.begin().await;

        let error = CaptureRuntime::recover_output(&runtime, &session, &operation, config, context)
            .await
            .unwrap_err();

        assert_eq!(error.fault_code, Some("speech_storage"));
        assert!(
            !runtime
                .lock()
                .await
                .as_ref()
                .unwrap()
                .has_capture_resources()
        );
    }

    #[tokio::test]
    async fn forwarding_buffers_during_output_loss_and_recovery_replays() {
        let root = tempfile::tempdir().unwrap();
        let session = Arc::new(super::super::Session::new(
            PipelineConfig::default(),
            CoreOptions {
                audio_host: "unused".into(),
                runtime_dir: root.path().to_string_lossy().into_owned(),
                instance_id: Uuid::nil(),
                deployment: DeploymentConfig::default(),
            },
        ));
        session.persist().await.unwrap();
        session.prepare().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while session.snapshot().await.state != simulmt_api::SessionState::Ready {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        session.start().await.unwrap();
        let context = session.run.current_context().await.unwrap();
        let old_output = session.runtime.lock().await.as_mut().unwrap().take_output();
        drop(old_output);
        let mut events = session.subscribe();
        let (sender, receiver) = mpsc::channel(8);
        let cancellation = CancellationToken::new();
        let forwarding = tokio::spawn(super::super::forward_translator(
            Arc::downgrade(&session),
            receiver,
            None,
            cancellation.clone(),
        ));
        let mut queued = speech(99);
        queued.origin = context;
        queued.event.session_id = session.id;
        queued.event.epoch = context.epoch;
        queued.event.source_generation = context.source_generation;
        queued.event.segment_id = "during-recovery".into();
        sender
            .send(TranslatorSignal::Translation(queued.event))
            .await
            .unwrap();
        sender
            .send(TranslatorSignal::Completed {
                duration_us: 0,
                context_position: 999,
            })
            .await
            .unwrap();
        let mut accepted_segment_id = None;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let event = events.recv().await.unwrap();
                match event.kind {
                    simulmt_api::SessionEventKind::Translation(ref translation)
                        if translation.source_text == "source" =>
                    {
                        accepted_segment_id = Some(translation.segment_id.clone());
                    }
                    simulmt_api::SessionEventKind::Metrics(ref metrics)
                        if metrics.context_position == 999 =>
                    {
                        break;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("forwarder did not finish buffering speech");
        let accepted_segment_id =
            accepted_segment_id.expect("accepted translation was not published");
        let operation = session.lifecycle.begin().await;
        CaptureRuntime::recover_output(
            &session.runtime,
            &session,
            &operation,
            PipelineConfig::default(),
            context,
        )
        .await
        .unwrap();
        drop(operation);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let event = events.recv().await.unwrap();
                if matches!(
                    event.kind,
                    simulmt_api::SessionEventKind::Playback(ref playback)
                        if playback.segment_id == accepted_segment_id
                            && playback.event_type == simulmt_api::PlaybackEventType::Finished
                ) {
                    break;
                }
            }
        })
        .await
        .expect("buffered speech did not reach playback after recovery");
        cancellation.cancel();
        let _ = forwarding.await;
        session.stop_model().await.unwrap();
    }

    #[tokio::test]
    async fn recovery_replays_speech_buffered_while_output_was_missing() {
        let root = tempfile::tempdir().unwrap();
        let config = PipelineConfig::default();
        let session = Arc::new(super::super::Session::new(
            config.clone(),
            CoreOptions {
                audio_host: "unused".into(),
                runtime_dir: root.path().to_string_lossy().into_owned(),
                instance_id: Uuid::nil(),
                deployment: DeploymentConfig::default(),
            },
        ));
        session.persist().await.unwrap();
        let context = session.run.begin().await;
        session.run.activate(context).await.unwrap();
        let runtime = Mutex::new(Some(CaptureRuntime::new(Box::new(TestTranslator {
            stopped: Arc::new(AtomicBool::new(false)),
        }))));
        let mut queued = speech(0);
        queued.origin = context;
        let outcome = runtime
            .lock()
            .await
            .as_mut()
            .unwrap()
            .submit_speech(queued, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(outcome, SpeechSubmission::Buffered);
        let operation = session.lifecycle.begin().await;

        CaptureRuntime::recover_output(&runtime, &session, &operation, config, context)
            .await
            .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while session.snapshot().await.metrics.playback_finished == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("buffered speech did not reach playback");
        runtime
            .lock()
            .await
            .as_mut()
            .unwrap()
            .stop_all()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pending_speech_replays_through_the_current_run_commit() {
        let run = CaptureRun::new(Uuid::nil(), 0);
        let context = run.begin().await;
        run.activate(context).await.unwrap();
        let mut queued = speech(0);
        queued.origin = context;
        let mut runtime = CaptureRuntime::default();
        let cancellation = CancellationToken::new();
        assert_eq!(
            runtime.submit_speech(queued, &cancellation).await.unwrap(),
            SpeechSubmission::Buffered
        );
        let submitted = Arc::new(AtomicBool::new(false));
        runtime.install_output(Box::new(TestOutput {
            stopped: Arc::new(AtomicBool::new(false)),
            submitted: Arc::clone(&submitted),
            fail_submit: false,
            fail_finish: false,
        }));
        let runtime = Mutex::new(Some(runtime));
        let lifecycle = Lifecycle::new();
        let operation = lifecycle.begin().await;

        CaptureRuntime::flush_pending_speech(&runtime, &run, &operation)
            .await
            .unwrap();

        assert!(submitted.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn failed_replay_restores_the_speech_at_the_queue_front() {
        let run = CaptureRun::new(Uuid::nil(), 0);
        let context = run.begin().await;
        run.activate(context).await.unwrap();
        let mut queued = speech(0);
        queued.origin = context;
        let mut runtime = CaptureRuntime::default();
        assert_eq!(
            runtime
                .submit_speech(queued, &CancellationToken::new())
                .await
                .unwrap(),
            SpeechSubmission::Buffered
        );
        runtime.install_output(Box::new(TestOutput {
            stopped: Arc::new(AtomicBool::new(false)),
            submitted: Arc::new(AtomicBool::new(false)),
            fail_submit: true,
            fail_finish: false,
        }));
        let runtime = Mutex::new(Some(runtime));
        let lifecycle = Lifecycle::new();
        let operation = lifecycle.begin().await;
        assert!(
            CaptureRuntime::flush_pending_speech(&runtime, &run, &operation)
                .await
                .is_err()
        );

        let submitted = Arc::new(AtomicBool::new(false));
        let mut guard = runtime.lock().await;
        guard.as_mut().unwrap().install_output(Box::new(TestOutput {
            stopped: Arc::new(AtomicBool::new(false)),
            submitted: Arc::clone(&submitted),
            fail_submit: false,
            fail_finish: false,
        }));
        drop(guard);
        CaptureRuntime::flush_pending_speech(&runtime, &run, &operation)
            .await
            .unwrap();
        assert!(submitted.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn stale_commit_drops_pending_speech_without_submitting() {
        let run = CaptureRun::new(Uuid::nil(), 0);
        let context = run.begin().await;
        run.activate(context).await.unwrap();
        let mut queued = speech(0);
        queued.origin = context;
        let mut runtime = CaptureRuntime::default();
        runtime
            .submit_speech(queued, &CancellationToken::new())
            .await
            .unwrap();
        let submitted = Arc::new(AtomicBool::new(false));
        runtime.install_output(Box::new(TestOutput {
            stopped: Arc::new(AtomicBool::new(false)),
            submitted: Arc::clone(&submitted),
            fail_submit: false,
            fail_finish: false,
        }));
        run.close(context.epoch).await;
        let runtime = Mutex::new(Some(runtime));
        let lifecycle = Lifecycle::new();
        let operation = lifecycle.begin().await;

        CaptureRuntime::flush_pending_speech(&runtime, &run, &operation)
            .await
            .unwrap();

        assert!(!submitted.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn output_finish_failure_crosses_the_runtime_seam() {
        let mut runtime = CaptureRuntime::with_output(Box::new(TestOutput {
            stopped: Arc::new(AtomicBool::new(false)),
            submitted: Arc::new(AtomicBool::new(false)),
            fail_submit: false,
            fail_finish: true,
        }));

        let error = runtime
            .finish_output(&CancellationToken::new())
            .await
            .unwrap_err();

        assert!(error.to_string().contains("injected output finish failure"));
    }

    #[tokio::test]
    async fn recovery_queue_is_bounded_and_drops_new_speech() {
        let mut runtime = CaptureRuntime::default();
        let cancellation = CancellationToken::new();

        for index in 0..PENDING_SPEECH_LIMIT {
            let outcome = runtime
                .submit_speech(speech(index as u64), &cancellation)
                .await
                .unwrap();
            assert_eq!(outcome, SpeechSubmission::Buffered);
        }
        let outcome = runtime
            .submit_speech(speech(PENDING_SPEECH_LIMIT as u64), &cancellation)
            .await
            .unwrap();
        assert_eq!(outcome, SpeechSubmission::Dropped);
    }

    #[tokio::test]
    async fn stop_capture_keeps_the_translator_and_is_idempotent() {
        let source_stopped = Arc::new(AtomicBool::new(false));
        let output_stopped = Arc::new(AtomicBool::new(false));
        let translator_stopped = Arc::new(AtomicBool::new(false));
        let mut runtime = CaptureRuntime::with_adapters(
            Box::new(TestSource {
                stopped: Arc::clone(&source_stopped),
                fail_stop: true,
            }),
            Box::new(TestOutput {
                stopped: Arc::clone(&output_stopped),
                submitted: Arc::new(AtomicBool::new(false)),
                fail_submit: false,
                fail_finish: false,
            }),
            Box::new(TestTranslator {
                stopped: Arc::clone(&translator_stopped),
            }),
        );

        assert!(runtime.stop_capture().await.is_err());
        assert!(source_stopped.load(Ordering::Acquire));
        assert!(output_stopped.load(Ordering::Acquire));
        assert!(!translator_stopped.load(Ordering::Acquire));
        assert!(runtime.stop_capture().await.unwrap());
    }

    #[tokio::test]
    async fn stop_all_finishes_cleanup_after_failure_and_is_idempotent() {
        let source_stopped = Arc::new(AtomicBool::new(false));
        let output_stopped = Arc::new(AtomicBool::new(false));
        let translator_stopped = Arc::new(AtomicBool::new(false));
        let mut runtime = CaptureRuntime::with_adapters(
            Box::new(TestSource {
                stopped: Arc::clone(&source_stopped),
                fail_stop: true,
            }),
            Box::new(TestOutput {
                stopped: Arc::clone(&output_stopped),
                submitted: Arc::new(AtomicBool::new(false)),
                fail_submit: false,
                fail_finish: false,
            }),
            Box::new(TestTranslator {
                stopped: Arc::clone(&translator_stopped),
            }),
        );

        let error = runtime.stop_all().await.unwrap_err();
        assert!(error.to_string().contains("injected source stop failure"));
        assert!(source_stopped.load(Ordering::Acquire));
        assert!(output_stopped.load(Ordering::Acquire));
        assert!(translator_stopped.load(Ordering::Acquire));

        runtime.stop_all().await.unwrap();
    }
}
