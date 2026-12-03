use nanocode_agent_core::{NanocodeError, Result, SessionInfo, SteerReceiptStatus};
use serde_json::{Value, value::RawValue};
use std::{future::Future, pin::Pin, sync::Arc};

#[cfg(not(target_family = "wasm"))]
pub type PolicyFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

#[cfg(target_family = "wasm")]
pub type PolicyFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + 'a>>;

pub enum Admission {
    Execute,

    Resume,

    Completed { checkpoint: Value, output: Value },

    Failed { checkpoint: Value, error: String },

    Cancelled,
}

pub enum Step {
    Execute,

    Interrupted,

    Replay(Value),
}

#[doc(hidden)]
pub struct EncodedState {
    pub json: Box<RawValue>,

    pub records: Vec<nanocode_durability::EncodedPayload>,
}

#[doc(hidden)]
pub enum JournalWrite {
    Advance(EncodedState),

    Complete {
        step_id: String,
        output: Box<RawValue>,
        records: Vec<nanocode_durability::EncodedPayload>,
    },
}

#[doc(hidden)]
pub enum Settlement {
    Complete(Box<RawValue>),

    Fail(String),

    FailAttempt(String),

    Cancel,
}

#[doc(hidden)]
pub struct BeginRequest<'a> {
    pub step_id: String,

    pub kind: String,

    pub input: StepInput<'a>,

    pub wire: Option<&'a crate::PreparedWire>,

    pub recovery: nanocode_durability::StepRecovery,
}

/// What a step begins with.
#[doc(hidden)]
pub enum StepInput<'a> {
    Encoded(Box<RawValue>),
    /// A tool call. Under claude_state 4 its step begins with the input's bytes alone (the step
    /// id names the call), shared with the response record they lie in when recorded holds
    /// them; otherwise with the {id, input, name} encoding every release writes.
    Tool {
        id: &'a str,
        name: &'a str,
        value: &'a Value,
        recorded: Option<nanocode_sync::SharedStr>,
    },
}

impl StepInput<'_> {
    /// Whether this build begins tool steps with their input bytes alone.
    pub fn tool_input_shared() -> bool {
        crate::formats::writes(crate::formats::SHARED_TOOL_INPUT)
    }

    /// A tool input's bytes alone: those in its response record, or else its value encoded.
    pub fn tool_input(&self) -> Option<serde_json::Result<nanocode_sync::SharedStr>> {
        let Self::Tool {
            value, recorded, ..
        } = self
        else {
            return None;
        };
        Some(match recorded {
            Some(recorded) => Ok(recorded.clone()),
            None => serde_json::to_string(value).map(nanocode_sync::SharedStr::from),
        })
    }

    /// The step input as the one encoded value this build writes, copying a tool input out
    /// of its record.
    pub fn into_encoded(self) -> serde_json::Result<Box<RawValue>> {
        match self {
            Self::Encoded(input) => Ok(input),
            tool if Self::tool_input_shared() => {
                let input = tool
                    .tool_input()
                    .unwrap_or_else(|| unreachable!("a tool step has an input"))?;
                RawValue::from_string(input.as_str().to_owned())
            }
            tool => tool
                .legacy_tool()
                .unwrap_or_else(|| unreachable!("a tool step has a legacy encoding")),
        }
    }

    /// Every encoding a tool step may have begun with, by this build or another: its input's
    /// recorded bytes, its value encoded, and the {id, input, name} wrapper.
    pub fn tool_encodings(&self) -> Vec<serde_json::Result<Box<RawValue>>> {
        let Self::Tool {
            value, recorded, ..
        } = self
        else {
            return Vec::new();
        };
        let mut encodings = Vec::with_capacity(3);
        if let Some(recorded) = recorded {
            encodings.push(RawValue::from_string(recorded.as_str().to_owned()));
        }
        encodings.push(serde_json::value::to_raw_value(value));
        encodings.extend(self.legacy_tool());
        encodings
    }

    /// The {id, input, name} encoding builds without claude_state 4 begin tool steps with,
    /// from the input's value as those builds encode it.
    pub fn legacy_tool(&self) -> Option<serde_json::Result<Box<RawValue>>> {
        #[derive(serde::Serialize)]
        struct Call<'a> {
            id: &'a str,
            input: &'a Value,
            name: &'a str,
        }
        let Self::Tool {
            id, name, value, ..
        } = self
        else {
            return None;
        };
        Some(serde_json::value::to_raw_value(&Call {
            id,
            input: value,
            name,
        }))
    }
}

pub struct ClaudeSteer {
    pub message_id: Option<String>,

    pub index: u32,

    pub accepted_after_model_call_index: u32,

    pub model_call_index: Option<u32>,

    pub input_json: String,
}

pub struct ClaudeContinuation {
    pub(crate) head: Value,
    pub(crate) pages: Option<crate::agent::ContinuationPages>,
}

impl ClaudeContinuation {
    #[must_use]
    pub const fn whole(cursor: Value) -> Self {
        Self {
            head: cursor,
            pages: None,
        }
    }

    #[must_use]
    pub fn model(&self) -> Option<&str> {
        self.head["template"]["model"].as_str()
    }
}

pub trait ClaudeExecutionPolicy: Send + Sync {
    fn state_id(&self) -> &str;
    fn admit(
        &self,
        id: String,
        input: Value,
        automatic: bool,
    ) -> PolicyFuture<'_, (String, Admission)>;
    fn begin_attempt(&self, id: String) -> PolicyFuture<'_, ()>;

    fn supports_steering(&self) -> bool {
        false
    }

    fn identified_steer_accepted(
        &self,
        _message_id: String,
        _input_json: String,
    ) -> PolicyFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }

    fn unfinished_operation(&self, _id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }

    fn steer_receipt(
        &self,
        _message_id: String,
        _input_json: String,
    ) -> PolicyFuture<'_, SteerReceiptStatus> {
        Box::pin(async { Ok(SteerReceiptStatus::Unknown) })
    }

    fn accept_steer(
        &self,
        _id: String,
        _message_id: Option<String>,
        _after: u32,
        _identity_json: String,
        _input_json: String,
    ) -> PolicyFuture<'_, Option<u32>> {
        Box::pin(async {
            Err(NanocodeError::InvalidRequest(
                "Claude execution policy does not support accept_steer".into(),
            ))
        })
    }
    fn carry_steers(
        &self,
        _id: String,
        _steers: Vec<(String, String, String)>,
    ) -> PolicyFuture<'_, Vec<Option<(u32, u32)>>> {
        Box::pin(async {
            Err(NanocodeError::InvalidRequest(
                "Claude execution policy does not support carry_steers".into(),
            ))
        })
    }
    fn retained_steers(&self, _id: String) -> PolicyFuture<'_, Vec<ClaudeSteer>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn withdraw_steer(&self, _id: String, _index: u32) -> PolicyFuture<'_, ()> {
        Box::pin(async {
            Err(NanocodeError::InvalidRequest(
                "Claude execution policy does not support withdraw_steer".into(),
            ))
        })
    }
    fn bind_steer(&self, _id: String, _index: u32, _boundary: u32) -> PolicyFuture<'_, ()> {
        Box::pin(async {
            Err(NanocodeError::InvalidRequest(
                "Claude execution policy does not support bind_steer".into(),
            ))
        })
    }
    fn bind_steers(
        &self,
        id: String,
        steers: std::ops::RangeInclusive<u32>,
        boundary: u32,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            for index in steers {
                self.bind_steer(id.clone(), index, boundary).await?;
            }
            Ok(())
        })
    }
    fn continuation(&self, id: String) -> PolicyFuture<'_, Option<Value>>;
    fn continuation_paged(&self, id: String) -> PolicyFuture<'_, Option<ClaudeContinuation>> {
        Box::pin(async move { Ok(self.continuation(id).await?.map(ClaudeContinuation::whole)) })
    }
    fn continuation_model(&self, id: String) -> PolicyFuture<'_, Option<String>> {
        Box::pin(async move {
            Ok(self
                .continuation(id)
                .await?
                .and_then(|cursor| cursor["template"]["model"].as_str().map(str::to_owned)))
        })
    }
    fn prefetch_continuation(&self, _id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn prefetch_continuation_ahead(
        &self,
        id: String,
        ahead: nanocode_agent_core::backend::BackendFuture<
            Option<nanocode_agent_core::backend::ContinuationAhead>,
        >,
    ) -> PolicyFuture<'_, nanocode_agent_core::backend::Prefetched> {
        Box::pin(async move {
            drop(ahead);
            Ok(if self.prefetch_continuation(id).await? {
                nanocode_agent_core::backend::Prefetched::Read
            } else {
                nanocode_agent_core::backend::Prefetched::Nothing
            })
        })
    }
    fn advance(&self, id: String, state: Value) -> PolicyFuture<'_, ()>;

    #[allow(clippy::boxed_local)]
    fn advance_encoded(&self, id: String, state: Box<RawValue>) -> PolicyFuture<'_, ()> {
        match serde_json::from_str(state.get()) {
            Ok(state) => self.advance(id, state),
            Err(error) => Box::pin(async move {
                Err(NanocodeError::InvalidRequest(format!(
                    "invalid encoded Claude execution state: {error}"
                )))
            }),
        }
    }
    fn begin_step(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Value,
    ) -> PolicyFuture<'_, Step>;

    #[allow(clippy::boxed_local)]
    fn begin_step_encoded(
        &self,
        id: String,
        step_id: String,
        kind: String,
        input: Box<RawValue>,
    ) -> PolicyFuture<'_, Step> {
        match serde_json::from_str(input.get()) {
            Ok(input) => self.begin_step(id, step_id, kind, input),
            Err(error) => Box::pin(async move {
                Err(NanocodeError::InvalidRequest(format!(
                    "invalid encoded Claude execution state: {error}"
                )))
            }),
        }
    }
    #[doc(hidden)]
    fn commit_writes<'a>(
        &'a self,
        id: String,
        writes: Vec<JournalWrite>,
        begin: Option<BeginRequest<'a>>,
    ) -> PolicyFuture<'a, Option<Step>> {
        Box::pin(async move {
            for write in writes {
                match write {
                    JournalWrite::Advance(state) => {
                        self.advance_encoded(id.clone(), state.json).await?;
                    }
                    JournalWrite::Complete {
                        step_id, output, ..
                    } => {
                        let output = serde_json::from_str(output.get())
                            .map_err(crate::agent::provider_error)?;
                        self.complete_step(id.clone(), step_id, output).await?;
                    }
                }
            }
            let Some(begin) = begin else {
                return Ok(None);
            };
            let input = match begin.wire {
                Some(wire) => wire
                    .legacy_durable_input()
                    .map_err(crate::agent::provider_error)?,
                None => begin
                    .input
                    .into_encoded()
                    .map_err(crate::agent::provider_error)?,
            };
            self.begin_step_encoded(id, begin.step_id, begin.kind, input)
                .await
                .map(Some)
        })
    }
    #[doc(hidden)]
    fn defer_writes(&self, id: String, writes: Vec<JournalWrite>) -> PolicyFuture<'_, ()> {
        Box::pin(async move { self.commit_writes(id, writes, None).await.map(|_| ()) })
    }
    fn complete_step(&self, id: String, step_id: String, output: Value) -> PolicyFuture<'_, ()>;
    fn complete(&self, id: String, checkpoint: Value, output: Value) -> PolicyFuture<'_, ()>;
    fn fail(&self, id: String, checkpoint: Value, error: String) -> PolicyFuture<'_, ()>;
    fn fail_attempt(&self, id: String, checkpoint: Value, error: String) -> PolicyFuture<'_, ()> {
        self.fail(id, checkpoint, error)
    }
    fn cancel(&self, id: String, checkpoint: Value) -> PolicyFuture<'_, ()>;

    #[doc(hidden)]
    fn pages_messages(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn resumed(&self, _id: &str) -> Option<u32> {
        None
    }

    #[doc(hidden)]
    fn passed(&self, _id: &str, _round: u32) {}

    #[doc(hidden)]
    fn journals_continuation(&self) -> bool {
        true
    }

    /// Record keys the last load read from the store, taken once.
    #[doc(hidden)]
    fn take_stored_records(&self) -> Option<std::collections::HashSet<String>> {
        None
    }

    #[doc(hidden)]
    fn restored_conversation(&self) -> PolicyFuture<'_, Option<ClaudeContinuation>> {
        Box::pin(async { Ok(None) })
    }

    #[doc(hidden)]
    fn holds_back_formats(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn memory_budget(&self) -> Option<nanocode_sync::Budget> {
        None
    }

    #[doc(hidden)]
    fn load_sequence(
        &self,
        _sequence: nanocode_durability::Sequence,
    ) -> PolicyFuture<'_, Vec<nanocode_durability::EncodedPayload>> {
        Box::pin(async {
            Err(NanocodeError::UnsupportedCapability {
                capability: "load_sequence",
            })
        })
    }

    #[doc(hidden)]
    fn sequence_references(
        &self,
        _sequence: nanocode_durability::Sequence,
        _from: usize,
    ) -> PolicyFuture<'_, Vec<nanocode_durability::EncodedPayload>> {
        Box::pin(async {
            Err(NanocodeError::UnsupportedCapability {
                capability: "sequence_references",
            })
        })
    }

    #[doc(hidden)]
    fn load_records(
        &self,
        _records: Vec<nanocode_durability::EncodedPayload>,
    ) -> PolicyFuture<'_, Vec<nanocode_durability::EncodedPayload>> {
        Box::pin(async {
            Err(NanocodeError::UnsupportedCapability {
                capability: "load_records",
            })
        })
    }

    #[doc(hidden)]
    fn pool(&self, _payload: nanocode_durability::EncodedPayload) -> PolicyFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }

    #[doc(hidden)]
    fn settle_encoded(
        &self,
        id: String,
        checkpoint: EncodedState,
        settlement: Settlement,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            let checkpoint: Value = serde_json::from_str(checkpoint.json.get())
                .map_err(crate::agent::provider_error)?;
            match settlement {
                Settlement::Complete(output) => {
                    let output =
                        serde_json::from_str(output.get()).map_err(crate::agent::provider_error)?;
                    self.complete(id, checkpoint, output).await
                }
                Settlement::Fail(error) => self.fail(id, checkpoint, error).await,
                Settlement::FailAttempt(error) => self.fail_attempt(id, checkpoint, error).await,
                Settlement::Cancel => self.cancel(id, checkpoint).await,
            }
        })
    }

    fn cancel_unstarted(&self, _id: String) -> PolicyFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn release(&self, id: String) -> PolicyFuture<'_, ()>;
    fn shutdown(&self) -> PolicyFuture<'_, ()>;
    fn checkpoint(&self, state: Value) -> PolicyFuture<'_, ()>;

    fn developer_notices(&self, _id: String) -> PolicyFuture<'_, Vec<(String, String)>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn initial_checkpoint(
        &self,
        _state: Value,
        _model: nanocode_agent_core::ModelSelection,
    ) -> PolicyFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    #[allow(clippy::boxed_local)]
    fn initial_checkpoint_encoded(
        &self,
        state: Box<RawValue>,
        model: nanocode_agent_core::ModelSelection,
    ) -> PolicyFuture<'_, ()> {
        match serde_json::from_str(state.get()) {
            Ok(state) => self.initial_checkpoint(state, model),
            Err(error) => Box::pin(async move {
                Err(NanocodeError::InvalidRequest(format!(
                    "invalid encoded Claude execution state: {error}"
                )))
            }),
        }
    }

    fn discard_initial(&self) -> PolicyFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    #[doc(hidden)]
    fn facts(&self) -> Option<&crate::durability::ClaudeFacts> {
        None
    }

    fn branch(&self, _child: &SessionInfo) -> Result<Option<Arc<dyn ClaudeExecutionPolicy>>> {
        Ok(None)
    }

    #[doc(hidden)]
    fn facts_store(&self) -> Option<nanocode_durability::SharedStore> {
        None
    }
}
