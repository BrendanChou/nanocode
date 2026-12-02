use std::fmt;
use std::sync::Arc;

use nanocode_durability_core::StoreError;
use nanocode_gatelog::{
    Accepted, Block, Call, ChunkKey, ChunkSink, ClientId, Codec, Committed, Content, Encoded,
    GateError, GateStore, Hash, Head, InputClass, Key, Kind, LiveContext, LiveError, Opened,
    Outcome, Resolution, Resume, Session, Status, ValueKind, Writer, WriterError, resolve,
};
use nanocode_workspace_fs::Digest;

use crate::compact::Window;
use crate::effects::Workspace;
use crate::roots::{Viewed, viewed};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub codec: Codec,
    pub at_risk: nanocode_gatelog::AtRisk,
    pub seen: Window,
    pub thinking: nanocode_gatelog::ThinkingRetention,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GatesError {
    Fenced(Head),
    Uncommitted,
    Stopped,
    Store(StoreError),
    Writer(WriterError),
    Live(LiveError),
    Facts(String),
}

impl fmt::Display for GatesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fenced(head) => write!(
                f,
                "another writer holds the session at epoch {} (gate {})",
                head.epoch, head.last
            ),
            Self::Uncommitted => {
                f.write_str("the store did not commit the gate; send the same gate again")
            }
            Self::Stopped => f.write_str("the session's owning task stopped"),
            Self::Store(error) => write!(f, "{error}"),
            Self::Writer(error) => write!(f, "{error}"),
            Self::Live(error) => write!(f, "{error}"),
            Self::Facts(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for GatesError {}

impl From<StoreError> for GatesError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<WriterError> for GatesError {
    fn from(error: WriterError) -> Self {
        Self::Writer(error)
    }
}

impl From<LiveError> for GatesError {
    fn from(error: LiveError) -> Self {
        Self::Live(error)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Batch {
    Ungated,
    Gated { head: Head, keys: Vec<(Call, Key)> },
}

enum Lane {
    Writing(Writer),
    Fenced(Head),
}

pub struct GateSession {
    store: Arc<dyn GateStore>,
    session: Session,
    policy: Policy,
    lane: Lane,
    pub(crate) facts: crate::facts::FactState,
    pub(crate) log: crate::facts::FactSeq,
    pub(crate) workspace: Option<Arc<dyn Workspace>>,
    viewed: Option<Viewed>,
}

impl GateSession {
    pub async fn open(
        store: Arc<dyn GateStore>,
        session: Session,
        policy: Policy,
    ) -> Result<Self, GatesError> {
        let mut resume = Resume::new(session.key());
        let Opened { claimed, stored } = store.open(&session, &mut resume).await?;
        let stored = match stored {
            Ok(head) => head,
            Err(error) => {
                if crate::sim::mutated(crate::sim::Mutation::LiveErrorMasked)
                    && let Err(live) = resume.finish(claimed)
                {
                    return Err(GatesError::Live(live));
                }
                return Err(GatesError::Store(error));
            }
        };
        if stored.epoch != claimed.epoch {
            return Err(GatesError::Fenced(stored));
        }
        let live = if stored.last == 0 {
            LiveContext::new(stored)
        } else {
            resume.finish(stored)?
        };
        Ok(Self::over(store, session, policy, live))
    }

    pub async fn read(
        store: Arc<dyn GateStore>,
        session: Session,
        policy: Policy,
    ) -> Result<Self, GatesError> {
        let mut resume = Resume::new(session.key());
        let stored = store.live(&session, &mut resume).await?;
        let live = if stored.last == 0 {
            LiveContext::new(stored)
        } else {
            resume.finish(stored)?
        };
        Ok(Self::over(store, session, policy, live))
    }

    fn over(
        store: Arc<dyn GateStore>,
        session: Session,
        policy: Policy,
        live: LiveContext,
    ) -> Self {
        let writer = Writer::new(session.clone(), live, policy.codec, policy.at_risk)
            .with_thinking(policy.thinking);
        Self {
            store,
            session,
            policy,
            lane: Lane::Writing(writer),
            facts: crate::facts::FactState::default(),
            log: crate::facts::FactSeq::default(),
            workspace: None,
            viewed: None,
        }
    }

    #[must_use]
    pub fn with_workspace(mut self, workspace: Option<Arc<dyn Workspace>>) -> Self {
        self.viewed = workspace
            .as_ref()
            .and_then(|workspace| workspace.roots())
            .map(|roots| roots.open(&self.session, self.referenced().into_iter()));
        self.workspace = workspace;
        self
    }

    fn referenced(&self) -> Vec<Digest> {
        let Ok(writer) = self.writer() else {
            return Vec::new();
        };
        writer
            .live()
            .entries()
            .iter()
            .map(|live| &live.entry)
            .chain(writer.pending())
            .filter_map(viewed)
            .collect()
    }

    #[must_use]
    pub const fn session(&self) -> &Session {
        &self.session
    }

    pub(crate) const fn store(&self) -> &Arc<dyn GateStore> {
        &self.store
    }

    #[must_use]
    pub const fn policy(&self) -> Policy {
        self.policy
    }

    #[must_use]
    pub const fn fenced(&self) -> Option<Head> {
        match self.lane {
            Lane::Writing(_) => None,
            Lane::Fenced(head) => Some(head),
        }
    }

    pub const fn writer(&self) -> Result<&Writer, GatesError> {
        match &self.lane {
            Lane::Writing(writer) => Ok(writer),
            Lane::Fenced(head) => Err(GatesError::Fenced(*head)),
        }
    }

    pub(crate) const fn writing(&mut self) -> Result<&mut Writer, GatesError> {
        match &mut self.lane {
            Lane::Writing(writer) => Ok(writer),
            Lane::Fenced(head) => Err(GatesError::Fenced(*head)),
        }
    }

    pub fn live(&self) -> Result<&LiveContext, GatesError> {
        self.writer().map(Writer::live)
    }

    pub fn input(
        &mut self,
        class: InputClass,
        id: ClientId,
        bytes: &[u8],
    ) -> Result<Accepted, GatesError> {
        Ok(self.writing()?.input(class, id, bytes)?)
    }

    pub async fn template(&mut self, digest: Hash, body: &[u8]) -> Result<(), GatesError> {
        let known = self.writer()?.live().template() == Some(digest);
        if !known && self.store.template(&digest).await?.is_none() {
            self.store.put_template(&digest, body).await?;
        }
        Ok(self.writing()?.template(digest)?)
    }

    pub async fn decision(&mut self, digest: Hash, body: &[u8]) -> Result<(), GatesError> {
        if self.store.template(&digest).await?.is_none() {
            self.store.put_template(&digest, body).await?;
        }
        Ok(self.writing()?.decided(digest)?)
    }

    pub fn value(&mut self, what: ValueKind, bytes: Vec<u8>) -> Result<(), GatesError> {
        Ok(self.writing()?.value(what, bytes)?)
    }

    pub async fn output(
        &mut self,
        call: u64,
        blocks: Vec<Block>,
        cost: u64,
        retrievable: bool,
    ) -> Result<Option<Committed>, GatesError> {
        let writer = self.writing()?;
        if !writer.output(call, blocks, cost, retrievable)? {
            return Ok(None);
        }
        writer.at_risk()?;
        self.flush().await.map(Some)
    }

    pub async fn ack(&mut self) -> Result<Option<Committed>, GatesError> {
        let writer = self.writing()?;
        if writer.pending().is_empty() || crate::sim::mutated(crate::sim::Mutation::AckSkipped) {
            return Ok(None);
        }
        writer.at_risk()?;
        self.flush().await.map(Some)
    }

    pub async fn batch(&mut self, calls: Vec<Call>) -> Result<Batch, GatesError> {
        if self.writing()?.batch(calls)?.is_none() {
            return Ok(Batch::Ungated);
        }
        let committed = self.flush().await?;
        let keys = self.writing()?.dispatch()?;
        Ok(Batch::Gated {
            head: committed.head,
            keys,
        })
    }

    pub fn result(
        &mut self,
        call: u64,
        block: u64,
        status: Status,
        bytes: &[u8],
    ) -> Result<(), GatesError> {
        Ok(self.writing()?.result(call, block, status, bytes)?)
    }

    pub fn reproduced(
        &mut self,
        call: u64,
        block: u64,
        status: Status,
        view: Content,
    ) -> Result<(), GatesError> {
        if let (Some(viewed), Content::Workspace { hash, .. }) = (&self.viewed, &view) {
            viewed.update(|viewed| viewed.insert(Digest(*hash)));
        }
        Ok(self.writing()?.reproduced(call, block, status, view)?)
    }

    pub async fn reply(&mut self, outcome: Outcome) -> Result<Committed, GatesError> {
        self.writing()?.reply(outcome)?;
        self.flush().await
    }

    pub fn published(&mut self) -> Result<(), GatesError> {
        Ok(self.writing()?.published()?)
    }

    pub async fn chunks(
        &self,
        keys: &[ChunkKey],
        sink: &mut dyn ChunkSink,
    ) -> Result<(), GatesError> {
        self.writer()?;
        Ok(self.store.chunks(&self.session, keys, sink).await?)
    }

    pub async fn flush(&mut self) -> Result<Committed, GatesError> {
        let writer = self.writer()?;
        let gate: Encoded = writer
            .sending()
            .cloned()
            .ok_or(GatesError::Writer(WriterError::NotSending))?;
        let before = writer.live().head();
        let resolution = match self.store.append(&self.session, before, &gate).await {
            Ok(head) => Resolution::Committed(head),
            Err(GateError::Fenced { head }) => Resolution::Fenced(head),
            Err(GateError::Backend(StoreError::NotCommitted(_))) => Resolution::Retry,
            Err(GateError::Uncertain | GateError::Backend(_)) => {
                let Some(tip) = self.store.tip(&self.session).await? else {
                    return Err(GatesError::Store(StoreError::NotCommitted(
                        "the session has no head".to_owned(),
                    )));
                };
                resolve(&gate, before, tip)
            }
        };
        match resolution {
            Resolution::Committed(head) => {
                let committed = self.writing()?.committed(head)?;
                if gate.header.kind == Kind::Compaction
                    && let Some(viewed) = &self.viewed
                    && !crate::sim::mutated(crate::sim::Mutation::RootsKept)
                {
                    viewed.set(self.referenced().into_iter().collect());
                }
                Ok(committed)
            }
            Resolution::Retry => Err(GatesError::Uncommitted),
            Resolution::Fenced(head) => {
                self.lane = Lane::Fenced(head);
                Err(GatesError::Fenced(head))
            }
        }
    }
}
