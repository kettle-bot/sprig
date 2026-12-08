//! Optional external admission controller: ask before each turn.
//!
//! When `BUZZ_ACP_ADMISSION_SOCKET` names a unix socket, every batch that
//! `dispatch_pending` is about to start first needs a lease from the
//! controller listening there. Kettle's hostd slot broker is the first such
//! controller (delineatormedia/kettle#521): it bounds how many turns run at
//! once on a host. When the variable is unset nothing here runs and dispatch
//! is unchanged.
//!
//! Protocol: newline-delimited JSON on one persistent connection, any number
//! of leases multiplexed on it.
//!
//! ```text
//! → {"op":"acquire","lease":"<uuid>"}
//! ← {"op":"queued","lease":"<uuid>","position":3}
//! ← {"op":"granted","lease":"<uuid>"}
//! ← {"op":"expired","lease":"<uuid>"}
//! ← {"op":"rejected","lease":"<uuid>","reason":"..."}
//! → {"op":"touch","lease":"<uuid>"}
//! → {"op":"heartbeat","leases":[...]}          (every 10 s while connected)
//! ← {"op":"heartbeat_ok","leases":[...]}
//! → {"op":"release","lease":"<uuid>","reason":"done|cancelled|timeout|error"}
//! ← {"op":"lost","lease":"<uuid>"}
//! → {"op":"attach","leases":[...]}             (after every reconnect)
//! ← {"op":"attached","held":[...],"queued":[...],"lost":[...]}
//! ```
//!
//! The module has two halves. [`spawn_io`] owns the socket (connect,
//! reconnect with backoff, framed reads and writes) and knows nothing about
//! leases. [`Admission`] is the lease state machine the main loop drives; it
//! is synchronous and emits [`Effect`]s (signed relay events, reactions, turn
//! cancellations) for the caller to carry out.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

#[cfg(unix)]
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::time::Instant;
#[cfg(unix)]
use tokio_util::codec::{Framed, LinesCodec};
use uuid::Uuid;

use crate::queue::{BatchEvent, FlushBatch, ThreadTags};
use crate::scope::SessionScope;

/// How often held leases are heartbeated while connected.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// A running turn whose lease no heartbeat has confirmed for this long is
/// stopped by buzz-acp itself: the controller may already have given its
/// capacity away.
pub const ACK_TIMEOUT: Duration = Duration::from_secs(30);
/// The waiting reply appears after this long in the queue.
pub const WAIT_NOTICE_AFTER: Duration = Duration::from_secs(30);
/// The waiting reply is edited at most this often.
pub const WAIT_EDIT_EVERY: Duration = Duration::from_secs(30);
/// After this long without a touch the waiting reply says so.
pub const STILL_WAITING_AFTER: Duration = Duration::from_secs(10 * 60);
/// Reconnect backoff bounds.
pub const BACKOFF_MIN: Duration = Duration::from_secs(1);
pub const BACKOFF_MAX: Duration = Duration::from_secs(10);
/// Longest line accepted from the controller.
const MAX_LINE: usize = 64 * 1024;
/// The controller's cap on lease ids per heartbeat or attach (hostd drops a
/// connection that sends more).
const MAX_LEASES_PER_REQUEST: usize = 16;
/// Unacknowledged releases at which no new lease is asked for. Releases are
/// never dropped (the controller would keep counting the lease); this only
/// stops new leases while a controller isn't answering, so the backlog
/// stays bounded by this plus the leases already asked for.
const MAX_OUTSTANDING_RELEASES: usize = 1024;

pub const HOURGLASS: &str = "⏳";
pub const TEXT_STILL_WAITING: &str =
    "Still waiting — Kettle is busy. I'll start as soon as a slot frees up.";
pub const TEXT_EXPIRED: &str =
    "Kettle was busy for an hour, so I didn't start this. Mention me again when you're ready.";
pub const TEXT_REJECTED: &str =
    "I can't run here: this Kettle is too small for my runtime. Ask your admin to check the plan.";
pub const TEXT_LOST: &str =
    "I lost contact with Kettle and stopped this task. Mention me to try again.";

/// The waiting reply's text: with the controller's queue position when known
/// ("I'm next" when nothing is ahead, kettle#561).
pub fn waiting_text(ahead: Option<u32>) -> String {
    match ahead {
        Some(0) => "Waiting for a free slot — I'm next.".to_string(),
        Some(n) => format!("Waiting for a free slot — {n} ahead of me."),
        None => "Waiting for a free slot.".to_string(),
    }
}

// ── Wire format ──────────────────────────────────────────────────────────

#[derive(Debug, Serialize, PartialEq, Eq)]
struct Request<'a> {
    op: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    lease: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    leases: Option<Vec<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
}

impl Request<'_> {
    fn line(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// A controller → buzz-acp message.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct Message {
    pub op: String,
    #[serde(default)]
    pub lease: Option<String>,
    #[serde(default)]
    pub position: Option<u32>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub leases: Option<Vec<String>>,
    #[serde(default)]
    pub held: Option<Vec<String>>,
    #[serde(default)]
    pub queued: Option<Vec<String>>,
    #[serde(default)]
    pub lost: Option<Vec<String>>,
}

/// What the I/O task reports to the main loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Io {
    Connected,
    Disconnected,
    Msg(Message),
}

// ── I/O task ─────────────────────────────────────────────────────────────

/// Start the connection task for the controller at `path`. Lines sent on the
/// returned channel are written while connected; lines queued while
/// disconnected are discarded, since [`Admission`] resends what matters when
/// it sees [`Io::Connected`].
pub fn spawn_io(path: PathBuf, events: mpsc::UnboundedSender<Io>) -> mpsc::UnboundedSender<String> {
    let (tx, rx) = mpsc::unbounded_channel();
    #[cfg(unix)]
    tokio::spawn(run_io(path, events, rx));
    #[cfg(not(unix))]
    {
        // No unix sockets: the controller stays unreachable and work waits,
        // which is the configured, fail-closed behavior.
        tracing::error!(path = %path.display(), "admission controller sockets need unix");
        drop((events, rx));
    }
    tx
}

#[cfg(unix)]
async fn run_io(
    path: PathBuf,
    events: mpsc::UnboundedSender<Io>,
    mut lines: mpsc::UnboundedReceiver<String>,
) {
    let mut backoff = BACKOFF_MIN;
    loop {
        let stream = match tokio::net::UnixStream::connect(&path).await {
            Ok(s) => s,
            Err(e) => {
                tracing::debug!(path = %path.display(), "admission controller unreachable: {e}");
                if !sleep_or_closed(&mut lines, backoff).await {
                    return;
                }
                backoff = (backoff * 2).min(BACKOFF_MAX);
                continue;
            }
        };
        backoff = BACKOFF_MIN;
        // Anything queued while disconnected is stale.
        while lines.try_recv().is_ok() {}
        tracing::info!(path = %path.display(), "admission controller connected");
        if events.send(Io::Connected).is_err() {
            return;
        }
        let mut framed = Framed::new(stream, LinesCodec::new_with_max_length(MAX_LINE));
        loop {
            tokio::select! {
                line = lines.recv() => match line {
                    Some(line) => {
                        if let Err(e) = framed.send(line).await {
                            tracing::warn!("admission controller write failed: {e}");
                            break;
                        }
                    }
                    None => return,
                },
                read = framed.next() => match read {
                    Some(Ok(line)) => match serde_json::from_str::<Message>(&line) {
                        Ok(m) => {
                            if events.send(Io::Msg(m)).is_err() {
                                return;
                            }
                        }
                        Err(e) => tracing::warn!("admission controller sent bad JSON: {e}"),
                    },
                    Some(Err(e)) => {
                        tracing::warn!("admission controller read failed: {e}");
                        break;
                    }
                    None => break,
                },
            }
        }
        tracing::warn!(path = %path.display(), "admission controller disconnected");
        if events.send(Io::Disconnected).is_err() {
            return;
        }
        if !sleep_or_closed(&mut lines, backoff).await {
            return;
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

/// Sleep `d`, discarding lines meanwhile; false when the sender is gone.
#[cfg(unix)]
async fn sleep_or_closed(lines: &mut mpsc::UnboundedReceiver<String>, d: Duration) -> bool {
    let deadline = tokio::time::sleep(d);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return true,
            line = lines.recv() => if line.is_none() { return false },
        }
    }
}

// ── Lease state machine ──────────────────────────────────────────────────

/// Something the main loop must do on the state machine's behalf.
#[derive(Debug, Clone)]
pub enum Effect {
    /// Submit a signed event (a notice, its edit, or its deletion) to the
    /// relay. Effects are carried out in order.
    Submit(nostr::Event),
    /// Add or remove a reaction on an event (hex id).
    React {
        event_id: String,
        emoji: &'static str,
        add: bool,
    },
    /// Stop the running turn in this scope and drop its batch: its lease is
    /// gone.
    Cancel(SessionScope),
}

/// What `dispatch_pending` does with a batch it is about to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// The lease is granted: claim a worker and run it.
    Dispatch,
    /// Not yet: requeue it unchanged.
    Hold,
    /// The controller refused it for good (expired or rejected): drop it.
    /// Its notice has been sent.
    Drop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    /// Asked for (or to be asked for) but not yet acknowledged.
    Pending,
    Queued,
    Granted,
    Expired,
    Rejected,
}

/// One reply thread's waiting notice.
#[derive(Debug, Clone)]
struct Notice {
    thread: ThreadTags,
    event_id: Option<nostr::EventId>,
    text: String,
}

#[derive(Debug)]
struct Waiting {
    id: String,
    channel_id: Uuid,
    status: Status,
    /// The controller has seen this lease (it answered queued or granted).
    acked: bool,
    /// An acquire for this lease was written. A lease never asked for needs
    /// no release.
    asked: bool,
    /// The grant was confirmed on the current connection (granted,
    /// heartbeat_ok or attached). Cleared on disconnect: a grant from an
    /// earlier connection may be gone, so it is not dispatched until attach
    /// confirms it.
    confirmed: bool,
    position: Option<u32>,
    since: Instant,
    last_touch: Instant,
    last_ack: Instant,
    last_edit: Option<Instant>,
    notices: Vec<Notice>,
    /// Events that carry ⏳.
    hourglass: Vec<String>,
    /// Events to mark with ⏳ once the batch is known to wait.
    triggers: Vec<String>,
}

#[derive(Debug)]
struct Running {
    id: String,
    scope: SessionScope,
    channel_id: Uuid,
    threads: Vec<ThreadTags>,
    last_ack: Instant,
    lost: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Owner {
    Waiting(SessionScope),
    Running(String),
}

/// The lease state machine. See the module docs.
pub struct Admission {
    tx: mpsc::UnboundedSender<String>,
    keys: Option<nostr::Keys>,
    connected: bool,
    waiting: HashMap<SessionScope, Waiting>,
    running: HashMap<String, Running>,
    owners: HashMap<String, Owner>,
    /// Releases not yet acknowledged with `released`, in order, with their
    /// reason. Replayed on every reconnect: a lease the controller still
    /// counts would otherwise hold capacity until it fences the container.
    releases: Vec<(String, String)>,
    effects: Vec<Effect>,
}

impl Admission {
    /// `tx` writes lines to the controller (see [`spawn_io`]); `keys` sign
    /// the user-facing notices (none: no notices).
    pub fn new(tx: mpsc::UnboundedSender<String>, keys: Option<nostr::Keys>) -> Self {
        Self {
            tx,
            keys,
            connected: false,
            waiting: HashMap::new(),
            running: HashMap::new(),
            owners: HashMap::new(),
            releases: Vec::new(),
            effects: Vec::new(),
        }
    }

    /// Effects produced since the last call, in order.
    pub fn take_effects(&mut self) -> Vec<Effect> {
        std::mem::take(&mut self.effects)
    }

    fn send(&self, req: Request<'_>) {
        if self.connected {
            let _ = self.tx.send(req.line());
        }
    }

    fn acquire(&self, id: &str) {
        self.send(Request {
            op: "acquire",
            lease: Some(id),
            leases: None,
            reason: None,
        });
    }

    /// Give a lease back, and keep asking until the controller acknowledges.
    fn release(&mut self, id: String, reason: &str) {
        self.send(Request {
            op: "release",
            lease: Some(&id),
            leases: None,
            reason: Some(reason),
        });
        if self.releases.iter().any(|(r, _)| *r == id) {
            return;
        }
        self.releases.push((id, reason.to_string()));
    }

    /// Give back a waiting lease, unless it was never asked for.
    fn release_waiting_lease(&mut self, w: Waiting, reason: &str) {
        self.owners.remove(&w.id);
        if w.asked {
            // Released even if unanswered: an acquire may be in flight.
            self.release(w.id, reason);
        }
    }

    /// Ask for every waiting lease not yet asked for, while connected and the
    /// release backlog is under [`MAX_OUTSTANDING_RELEASES`].
    fn ask_unasked(&mut self) {
        if !self.connected {
            return;
        }
        if self.releases.len() >= MAX_OUTSTANDING_RELEASES {
            tracing::warn!(
                outstanding = self.releases.len(),
                "admission: releases unacknowledged; holding new leases"
            );
            return;
        }
        let ids: Vec<String> = self
            .waiting
            .values_mut()
            .filter(|w| !w.asked)
            .map(|w| {
                w.asked = true;
                w.id.clone()
            })
            .collect();
        for id in ids {
            self.acquire(&id);
        }
    }

    /// True while a release waits for the controller's acknowledgement.
    pub fn has_outstanding_releases(&self) -> bool {
        !self.releases.is_empty()
    }

    /// Send `op` naming `ids`, at most [`MAX_LEASES_PER_REQUEST`] per line.
    fn send_leases(&self, op: &str, ids: &[String]) {
        for chunk in ids.chunks(MAX_LEASES_PER_REQUEST) {
            self.send(Request {
                op,
                lease: None,
                leases: Some(chunk.iter().map(String::as_str).collect()),
                reason: None,
            });
        }
    }

    /// Decide a batch's fate just before a worker would be claimed for it.
    pub fn gate(&mut self, batch: &FlushBatch, now: Instant) -> Gate {
        let scope = &batch.scope;
        if let Some(w) = self.waiting.get_mut(scope) {
            for t in batch_threads(&batch.events) {
                if !w.notices.iter().any(|n| n.thread == t) {
                    w.notices.push(Notice {
                        thread: t,
                        event_id: None,
                        text: String::new(),
                    });
                }
            }
            return match w.status {
                // Only a grant confirmed on this connection within the
                // last ACK_TIMEOUT: a silent controller may have lost it.
                Status::Granted
                    if self.connected
                        && w.confirmed
                        && now.duration_since(w.last_ack) < ACK_TIMEOUT =>
                {
                    Gate::Dispatch
                }
                Status::Expired | Status::Rejected => {
                    let id = w.id.clone();
                    self.waiting.remove(scope);
                    self.owners.remove(&id);
                    Gate::Drop
                }
                _ => Gate::Hold,
            };
        }
        let id = Uuid::new_v4().to_string();
        let w = Waiting {
            id: id.clone(),
            channel_id: batch.channel_id,
            status: Status::Pending,
            acked: false,
            asked: false,
            confirmed: false,
            position: None,
            since: now,
            last_touch: now,
            last_ack: now,
            last_edit: None,
            notices: batch_threads(&batch.events)
                .into_iter()
                .map(|thread| Notice {
                    thread,
                    event_id: None,
                    text: String::new(),
                })
                .collect(),
            hourglass: Vec::new(),
            triggers: batch
                .events
                .iter()
                .map(BatchEvent::routing_event_id)
                .collect(),
        };
        self.owners
            .insert(id.clone(), Owner::Waiting(scope.clone()));
        self.waiting.insert(scope.clone(), w);
        self.ask_unasked();
        if !self.waiting.get(scope).is_some_and(|w| w.asked) {
            // Queued locally until the controller is back (or answers).
            self.mark_waiting(scope);
        }
        Gate::Hold
    }

    /// A worker was claimed and the turn `turn_id` started for `scope`, whose
    /// gate said [`Gate::Dispatch`].
    pub fn dispatched(&mut self, scope: &SessionScope, turn_id: &str) {
        let Some(w) = self.waiting.remove(scope) else {
            return;
        };
        self.owners
            .insert(w.id.clone(), Owner::Running(turn_id.to_string()));
        self.running.insert(
            turn_id.to_string(),
            Running {
                id: w.id,
                scope: scope.clone(),
                channel_id: w.channel_id,
                threads: w.notices.into_iter().map(|n| n.thread).collect(),
                // The last real acknowledgement, not the dispatch time.
                last_ack: w.last_ack,
                lost: false,
            },
        );
    }

    /// The turn ended (`reason`: done, cancelled, timeout or error): release
    /// its lease.
    pub fn finished(&mut self, turn_id: &str, reason: &str) {
        let Some(r) = self.running.remove(turn_id) else {
            return;
        };
        self.owners.remove(&r.id);
        self.release(r.id, reason);
    }

    /// Forget a running turn whose worker may still be executing, without
    /// releasing or heartbeating its lease again: the controller fences it
    /// once the heartbeats stop, rather than granting the slot elsewhere.
    pub fn abandon(&mut self, turn_id: &str) {
        let Some(r) = self.running.remove(turn_id) else {
            return;
        };
        self.owners.remove(&r.id);
        tracing::warn!(lease = %r.id, "abandoning lease of an unconfirmed stop for the controller to fence");
    }

    /// Drop the leases of turns that ended without a result (`live` says
    /// which turn ids still run): the panic and recovery paths. Nothing
    /// confirmed that such a worker stopped, so the lease is abandoned, not
    /// released: the controller fences it once its heartbeats stop.
    pub fn reap(&mut self, live: impl Fn(&str) -> bool) {
        let gone: Vec<String> = self.running.keys().filter(|t| !live(t)).cloned().collect();
        for t in gone {
            self.abandon(&t);
        }
    }

    /// Give back the leases of waiting batches that left the queue some
    /// other way (`pending` says which scopes still have one), and tidy their
    /// ⏳ and replies. Without this a later grant would hold a slot forever.
    pub fn retain_waiting(&mut self, pending: impl Fn(&SessionScope) -> bool) {
        let gone: Vec<SessionScope> = self
            .waiting
            .keys()
            .filter(|s| !pending(s))
            .cloned()
            .collect();
        for scope in gone {
            self.clear_waiting(&scope, None);
            let Some(w) = self.waiting.remove(&scope) else {
                continue;
            };
            self.release_waiting_lease(w, "cancelled");
        }
    }

    /// Shutting down: give back every waiting batch's lease (those batches
    /// will never run). Running turns keep theirs until [`finished`] reports
    /// that their worker stopped; a turn whose stop can't be confirmed keeps
    /// its lease for the controller to fence.
    ///
    /// [`finished`]: Self::finished
    pub fn release_waiting(&mut self, reason: &str) {
        let scopes: Vec<SessionScope> = self.waiting.keys().cloned().collect();
        for scope in scopes {
            self.clear_waiting(&scope, None);
            if let Some(w) = self.waiting.remove(&scope) {
                self.release_waiting_lease(w, reason);
            }
        }
    }

    /// An accepted event joined `scope`'s queue. A mention of this agent
    /// resets a waiting lease's expiry (`touch`) and gets ⏳ like the rest.
    pub fn ingress(
        &mut self,
        scope: &SessionScope,
        event: &BatchEvent,
        mention: bool,
        now: Instant,
    ) {
        let Some(w) = self.waiting.get_mut(scope) else {
            return;
        };
        if matches!(
            w.status,
            Status::Expired | Status::Rejected | Status::Granted
        ) {
            return;
        }
        let target = event.routing_event_id();
        if !w.triggers.contains(&target) {
            w.triggers.push(target);
        }
        let mut thread = event.routing_thread_tags();
        thread.mentioned_pubkeys.clear();
        if !w.notices.iter().any(|n| n.thread == thread) {
            w.notices.push(Notice {
                thread,
                event_id: None,
                text: String::new(),
            });
        }
        let touch = (mention && w.acked).then(|| w.id.clone());
        if mention {
            w.last_touch = now;
        }
        let shows = !w.hourglass.is_empty();
        if let Some(id) = touch {
            self.send(Request {
                op: "touch",
                lease: Some(&id),
                leases: None,
                reason: None,
            });
        }
        if shows {
            self.mark_waiting(scope);
        }
    }

    /// Queued batches of a channel were dropped (membership removed): give
    /// their leases back.
    pub fn channel_dropped(&mut self, channel_id: Uuid) {
        let scopes: Vec<SessionScope> = self
            .waiting
            .iter()
            .filter(|(_, w)| w.channel_id == channel_id)
            .map(|(s, _)| s.clone())
            .collect();
        for s in scopes {
            self.clear_waiting(&s, None);
            let Some(w) = self.waiting.remove(&s) else {
                continue;
            };
            self.release_waiting_lease(w, "cancelled");
        }
    }

    /// Feed one report from the I/O task. Returns true when a waiting batch
    /// may now dispatch or must be dropped (call `dispatch_pending`).
    pub fn on_io(&mut self, io: Io, now: Instant) -> bool {
        match io {
            Io::Connected => {
                self.connected = true;
                // Unacknowledged releases first: the controller may never
                // have seen them (hostd acknowledges a repeat as well).
                for (id, reason) in self.releases.clone() {
                    self.send(Request {
                        op: "release",
                        lease: Some(&id),
                        leases: None,
                        reason: Some(&reason),
                    });
                }
                let known: Vec<String> = self
                    .waiting
                    .values()
                    .filter(|w| w.acked)
                    .map(|w| w.id.clone())
                    .chain(self.running.values().map(|r| r.id.clone()))
                    .collect();
                self.send_leases("attach", &known);
                // Asked before but never answered: the answer may be lost.
                let retry: Vec<String> = self
                    .waiting
                    .values()
                    .filter(|w| w.asked && !w.acked && w.status == Status::Pending)
                    .map(|w| w.id.clone())
                    .collect();
                for id in retry {
                    self.acquire(&id);
                }
                self.ask_unasked();
                false
            }
            Io::Disconnected => {
                self.connected = false;
                for w in self.waiting.values_mut() {
                    w.confirmed = false;
                }
                false
            }
            Io::Msg(m) => self.on_message(m, now),
        }
    }

    fn on_message(&mut self, m: Message, now: Instant) -> bool {
        let lease = m.lease.clone().unwrap_or_default();
        match m.op.as_str() {
            "queued" => {
                if let Some(scope) = self.waiting_scope(&lease) {
                    let Some(w) = self.waiting.get_mut(&scope) else {
                        return false;
                    };
                    if matches!(w.status, Status::Pending | Status::Queued) {
                        w.status = Status::Queued;
                        w.acked = true;
                        w.position = m.position;
                        self.mark_waiting(&scope);
                    }
                }
                false
            }
            "granted" => self.granted(&lease, now),
            "expired" => self.refused(&lease, Status::Expired, TEXT_EXPIRED),
            "rejected" => {
                tracing::warn!(lease, reason = ?m.reason, "admission controller rejected a turn");
                self.refused(&lease, Status::Rejected, TEXT_REJECTED)
            }
            "lost" => self.lost(&lease, now),
            "heartbeat_ok" => {
                for id in m.leases.unwrap_or_default() {
                    self.confirm(&id, now);
                }
                false
            }
            "attached" => {
                let mut dispatch = false;
                for id in m.held.unwrap_or_default() {
                    self.confirm(&id, now);
                    dispatch |= self.granted(&id, now);
                }
                for id in m.queued.unwrap_or_default() {
                    if let Some(w) = self
                        .waiting_scope(&id)
                        .and_then(|scope| self.waiting.get_mut(&scope))
                    {
                        if matches!(w.status, Status::Pending | Status::Queued | Status::Granted) {
                            w.status = Status::Queued;
                            w.acked = true;
                            w.confirmed = false;
                        }
                    }
                }
                for id in m.lost.unwrap_or_default() {
                    dispatch |= self.lost(&id, now);
                }
                dispatch
            }
            "released" => {
                self.releases.retain(|(id, _)| *id != lease);
                self.ask_unasked();
                false
            }
            "error" => {
                tracing::warn!(reason = ?m.reason, "admission controller reported an error");
                false
            }
            other => {
                tracing::debug!(op = other, "admission controller: unknown message");
                false
            }
        }
    }

    fn waiting_scope(&self, id: &str) -> Option<SessionScope> {
        match self.owners.get(id) {
            Some(Owner::Waiting(scope)) => Some(scope.clone()),
            _ => None,
        }
    }

    fn confirm(&mut self, id: &str, now: Instant) {
        match self.owners.get(id) {
            Some(Owner::Running(turn)) => {
                if let Some(r) = self.running.get_mut(turn) {
                    r.last_ack = now;
                }
            }
            Some(Owner::Waiting(scope)) => {
                if let Some(w) = self.waiting.get_mut(scope) {
                    w.last_ack = now;
                    // Only held leases are confirmed: the grant is current.
                    w.confirmed = w.status == Status::Granted;
                }
            }
            None => {}
        }
    }

    fn granted(&mut self, id: &str, now: Instant) -> bool {
        let Some(scope) = self.waiting_scope(id) else {
            return false;
        };
        let Some(w) = self.waiting.get_mut(&scope) else {
            return false;
        };
        if !matches!(w.status, Status::Pending | Status::Queued | Status::Granted) {
            return false;
        }
        w.status = Status::Granted;
        w.acked = true;
        w.confirmed = true;
        w.last_ack = now;
        self.clear_waiting(&scope, None);
        true
    }

    fn refused(&mut self, id: &str, status: Status, text: &str) -> bool {
        let Some(scope) = self.waiting_scope(id) else {
            return false;
        };
        let Some(w) = self.waiting.get_mut(&scope) else {
            return false;
        };
        w.status = status;
        self.clear_waiting(&scope, Some(text));
        true
    }

    fn lost(&mut self, id: &str, now: Instant) -> bool {
        match self.owners.get(id).cloned() {
            Some(Owner::Running(turn)) => {
                self.stop_running(&turn);
                false
            }
            Some(Owner::Waiting(scope)) => {
                // The controller no longer knows it (a grant included):
                // ask again, and show the batch as waiting.
                let Some(w) = self.waiting.get_mut(&scope) else {
                    return false;
                };
                w.status = Status::Pending;
                w.acked = false;
                w.confirmed = false;
                w.last_ack = now;
                let id = w.id.clone();
                self.acquire(&id);
                self.mark_waiting(&scope);
                false
            }
            None => false,
        }
    }

    fn stop_running(&mut self, turn: &str) {
        let Some(r) = self.running.get_mut(turn) else {
            return;
        };
        if r.lost {
            return;
        }
        r.lost = true;
        tracing::warn!(lease = %r.id, "admission lease lost; stopping the turn");
        let (scope, channel_id, threads) = (r.scope.clone(), r.channel_id, r.threads.clone());
        self.effects.push(Effect::Cancel(scope));
        for t in threads {
            if let Some(ev) = self.notice_event(channel_id, &t, TEXT_LOST) {
                self.effects.push(Effect::Submit(ev));
            }
        }
    }

    /// Run every [`HEARTBEAT_INTERVAL`]: heartbeat held leases, stop turns
    /// whose lease went unconfirmed for [`ACK_TIMEOUT`], and keep the waiting
    /// replies current.
    pub fn tick(&mut self, now: Instant) {
        let held: Vec<String> = self
            .running
            .values()
            .filter(|r| !r.lost)
            .map(|r| r.id.clone())
            .chain(
                self.waiting
                    .values()
                    .filter(|w| w.status == Status::Granted)
                    .map(|w| w.id.clone()),
            )
            .collect();
        self.send_leases("heartbeat", &held);
        // An unclaimed grant the controller stopped confirming may be gone:
        // ask again (an acquire for a held lease just answers granted).
        if self.connected {
            let stale: Vec<String> = self
                .waiting
                .values_mut()
                .filter(|w| {
                    w.status == Status::Granted && now.duration_since(w.last_ack) >= ACK_TIMEOUT
                })
                .map(|w| {
                    w.status = Status::Pending;
                    w.confirmed = false;
                    w.last_ack = now;
                    w.id.clone()
                })
                .collect();
            for id in stale {
                self.acquire(&id);
            }
        }
        let stale: Vec<String> = self
            .running
            .iter()
            .filter(|(_, r)| !r.lost && now.duration_since(r.last_ack) >= ACK_TIMEOUT)
            .map(|(t, _)| t.clone())
            .collect();
        for t in stale {
            self.stop_running(&t);
        }
        let scopes: Vec<SessionScope> = self.waiting.keys().cloned().collect();
        for scope in scopes {
            self.refresh_notice(&scope, now);
        }
    }

    fn refresh_notice(&mut self, scope: &SessionScope, now: Instant) {
        let connected = self.connected;
        let Some(w) = self.waiting.get(scope) else {
            return;
        };
        if !matches!(w.status, Status::Pending | Status::Queued) {
            return;
        }
        if now.duration_since(w.since) < WAIT_NOTICE_AFTER {
            return;
        }
        if w.last_edit
            .is_some_and(|t| now.duration_since(t) < WAIT_EDIT_EVERY)
        {
            return;
        }
        let text = if now.duration_since(w.last_touch) >= STILL_WAITING_AFTER {
            TEXT_STILL_WAITING.to_string()
        } else if connected && w.status == Status::Queued {
            waiting_text(w.position)
        } else {
            waiting_text(None)
        };
        self.mark_waiting(scope);
        let Some(w) = self.waiting.get_mut(scope) else {
            return;
        };
        let channel_id = w.channel_id;
        let mut out = Vec::new();
        let mut changed = false;
        for n in &mut w.notices {
            if n.text == text {
                continue;
            }
            let ev = match n.event_id {
                None => notice_event(self.keys.as_ref(), channel_id, &n.thread, &text),
                Some(id) => edit_event(self.keys.as_ref(), channel_id, id, &text),
            };
            if let Some(ev) = ev {
                if n.event_id.is_none() {
                    n.event_id = Some(ev.id);
                }
                n.text = text.clone();
                changed = true;
                out.push(Effect::Submit(ev));
            }
        }
        if changed {
            w.last_edit = Some(now);
        }
        self.effects.extend(out);
    }

    /// Put ⏳ on the batch's events that don't carry it yet.
    fn mark_waiting(&mut self, scope: &SessionScope) {
        let Some(w) = self.waiting.get_mut(scope) else {
            return;
        };
        for t in &w.triggers {
            if !w.hourglass.contains(t) {
                w.hourglass.push(t.clone());
                self.effects.push(Effect::React {
                    event_id: t.clone(),
                    emoji: HOURGLASS,
                    add: true,
                });
            }
        }
    }

    /// The wait is over: take ⏳ off, and either delete the waiting replies
    /// (`final_text` none: granted) or leave `final_text` in each thread.
    fn clear_waiting(&mut self, scope: &SessionScope, final_text: Option<&str>) {
        let keys = self.keys.clone();
        let Some(w) = self.waiting.get_mut(scope) else {
            return;
        };
        for t in w.hourglass.drain(..) {
            self.effects.push(Effect::React {
                event_id: t,
                emoji: HOURGLASS,
                add: false,
            });
        }
        let channel_id = w.channel_id;
        for n in &mut w.notices {
            let ev = match (n.event_id.take(), final_text) {
                (Some(id), None) => delete_event(keys.as_ref(), channel_id, id),
                (Some(id), Some(text)) => edit_event(keys.as_ref(), channel_id, id, text),
                (None, Some(text)) => notice_event(keys.as_ref(), channel_id, &n.thread, text),
                (None, None) => None,
            };
            n.text.clear();
            if let Some(ev) = ev {
                self.effects.push(Effect::Submit(ev));
            }
        }
        w.last_edit = None;
    }

    fn notice_event(
        &self,
        channel_id: Uuid,
        thread: &ThreadTags,
        text: &str,
    ) -> Option<nostr::Event> {
        notice_event(self.keys.as_ref(), channel_id, thread, text)
    }
}

/// The distinct reply threads of a batch, in order.
fn batch_threads(events: &[BatchEvent]) -> Vec<ThreadTags> {
    let mut out: Vec<ThreadTags> = Vec::new();
    for e in events {
        let mut t = e.routing_thread_tags();
        t.mentioned_pubkeys.clear();
        if !out.contains(&t) {
            out.push(t);
        }
    }
    out
}

fn notice_event(
    keys: Option<&nostr::Keys>,
    channel_id: Uuid,
    thread: &ThreadTags,
    text: &str,
) -> Option<nostr::Event> {
    crate::pool::build_failure_notice_event(keys?, channel_id, thread, text)
}

fn edit_event(
    keys: Option<&nostr::Keys>,
    channel_id: Uuid,
    target: nostr::EventId,
    text: &str,
) -> Option<nostr::Event> {
    let builder = buzz_sdk::build_edit(channel_id, target, text).ok()?;
    builder.sign_with_keys(keys?).ok()
}

fn delete_event(
    keys: Option<&nostr::Keys>,
    channel_id: Uuid,
    target: nostr::EventId,
) -> Option<nostr::Event> {
    let builder = buzz_sdk::build_delete_message(channel_id, target).ok()?;
    builder.sign_with_keys(keys?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nostr::{EventBuilder, Keys, Kind, Tag};
    use serde_json::Value;

    const EDIT: u16 = 40003;
    const DELETE: u16 = 9005;

    fn event(content: &str, root: Option<&str>) -> nostr::Event {
        let mut tags = Vec::new();
        if let Some(root) = root {
            tags.push(Tag::parse(["e", root, "", "root"]).unwrap());
            tags.push(Tag::parse(["e", root, "", "reply"]).unwrap());
        }
        EventBuilder::new(Kind::Custom(9), content)
            .tags(tags)
            .sign_with_keys(&Keys::generate())
            .unwrap()
    }

    fn batch_event(event: nostr::Event) -> BatchEvent {
        BatchEvent {
            event,
            prompt_tag: String::new(),
            received_at: std::time::Instant::now(),
            edit: None,
        }
    }

    fn batch(scope: &SessionScope, events: Vec<nostr::Event>) -> FlushBatch {
        FlushBatch {
            channel_id: scope.channel_id(),
            scope: scope.clone(),
            events: events.into_iter().map(batch_event).collect(),
            cancelled_events: Vec::new(),
            cancel_reason: None,
        }
    }

    fn conversation() -> SessionScope {
        SessionScope::Conversation {
            channel_id: Uuid::new_v4(),
        }
    }

    struct Rig {
        adm: Admission,
        rx: mpsc::UnboundedReceiver<String>,
        t0: Instant,
    }

    impl Rig {
        fn new(connected: bool) -> Self {
            let (tx, rx) = mpsc::unbounded_channel();
            let mut adm = Admission::new(tx, Some(Keys::generate()));
            let t0 = Instant::now();
            if connected {
                assert!(!adm.on_io(Io::Connected, t0));
            }
            Self { adm, rx, t0 }
        }

        fn at(&self, secs: u64) -> Instant {
            self.t0 + Duration::from_secs(secs)
        }

        /// Lines written to the controller since the last call.
        fn sent(&mut self) -> Vec<Value> {
            let mut out = Vec::new();
            while let Ok(line) = self.rx.try_recv() {
                out.push(serde_json::from_str(&line).unwrap());
            }
            out
        }

        fn reply(&mut self, json: Value, secs: u64) -> bool {
            let m: Message = serde_json::from_value(json).unwrap();
            let now = self.at(secs);
            self.adm.on_io(Io::Msg(m), now)
        }

        /// Gate a new batch and return the lease id it asked for.
        fn acquire(&mut self, b: &FlushBatch) -> String {
            let now = self.t0;
            assert_eq!(self.adm.gate(b, now), Gate::Hold);
            let sent = self.sent();
            assert_eq!(sent.len(), 1, "{sent:?}");
            assert_eq!(sent[0]["op"], "acquire");
            sent[0]["lease"].as_str().unwrap().to_string()
        }

        /// Gate, queue and grant a batch, then start its turn.
        fn run(&mut self, b: &FlushBatch, turn: &str) -> String {
            let id = self.acquire(b);
            assert!(self.reply(serde_json::json!({"op":"granted","lease":id}), 0));
            let now = self.t0;
            assert_eq!(self.adm.gate(b, now), Gate::Dispatch);
            self.adm.dispatched(&b.scope, turn);
            self.adm.take_effects();
            id
        }
    }

    fn submits(effects: &[Effect]) -> Vec<&nostr::Event> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::Submit(ev) => Some(ev),
                _ => None,
            })
            .collect()
    }

    fn reactions(effects: &[Effect]) -> Vec<(String, bool)> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::React {
                    event_id,
                    emoji,
                    add,
                } => {
                    assert_eq!(*emoji, HOURGLASS);
                    Some((event_id.clone(), *add))
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn holds_until_granted_then_dispatches_and_releases_once() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);

        // Asking again for the same scope reuses the lease.
        assert_eq!(r.adm.gate(&b, r.t0), Gate::Hold);
        assert!(r.sent().is_empty());
        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":id,"position":0}),
            1
        ));
        assert_eq!(r.adm.gate(&b, r.t0), Gate::Hold);

        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 2));
        assert_eq!(r.adm.gate(&b, r.t0), Gate::Dispatch);
        r.adm.dispatched(&scope, "turn-1");

        r.adm.finished("turn-1", "done");
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"release","lease":id,"reason":"done"})]
        );
        r.adm.finished("turn-1", "done");
        assert!(r.sent().is_empty(), "a turn releases its lease once");

        // The scope's next batch needs a new lease.
        let next = r.acquire(&b);
        assert_ne!(next, id);
    }

    #[test]
    fn nothing_dispatches_while_disconnected() {
        let mut r = Rig::new(false);
        let scope = conversation();
        let ev = event("hi", None);
        let b = batch(&scope, vec![ev.clone()]);
        assert_eq!(r.adm.gate(&b, r.t0), Gate::Hold);
        assert!(r.sent().is_empty(), "no writes while disconnected");
        // Queued locally: ⏳ right away.
        assert_eq!(
            reactions(&r.adm.take_effects()),
            vec![(ev.id.to_hex(), true)]
        );

        assert!(!r.adm.on_io(Io::Connected, r.t0));
        let sent = r.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["op"], "acquire");
        let id = sent[0]["lease"].as_str().unwrap().to_string();
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 1));

        // A grant is not enough once the controller is gone.
        assert!(!r.adm.on_io(Io::Disconnected, r.t0));
        assert_eq!(r.adm.gate(&b, r.t0), Gate::Hold);
    }

    #[test]
    fn waiting_reply_appears_after_30s_tracks_position_and_goes_on_grant() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let root_a = event("root a", None).id.to_hex();
        let root_b = event("root b", None).id.to_hex();
        let ea = event("in a", Some(&root_a));
        let eb = event("in b", Some(&root_b));
        let b = batch(&scope, vec![ea.clone(), eb.clone()]);
        let id = r.acquire(&b);

        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":id,"position":2}),
            1
        ));
        let fx = r.adm.take_effects();
        assert_eq!(
            reactions(&fx),
            vec![(ea.id.to_hex(), true), (eb.id.to_hex(), true)]
        );
        assert!(submits(&fx).is_empty());

        r.adm.tick(r.at(29));
        assert!(
            submits(&r.adm.take_effects()).is_empty(),
            "no reply before 30 s"
        );

        r.adm.tick(r.at(30));
        let fx = r.adm.take_effects();
        let posts = submits(&fx);
        assert_eq!(posts.len(), 2, "one reply per thread");
        for p in &posts {
            assert_eq!(p.content, "Waiting for a free slot — 2 ahead of me.");
        }
        let posted: Vec<nostr::EventId> = posts.iter().map(|p| p.id).collect();
        assert!(reactions(&fx).is_empty(), "⏳ is not added twice");

        // Position moves, but edits are at most every 30 s.
        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":id,"position":1}),
            40
        ));
        r.adm.tick(r.at(50));
        assert!(submits(&r.adm.take_effects()).is_empty());
        r.adm.tick(r.at(60));
        let fx = r.adm.take_effects();
        let edits = submits(&fx);
        assert_eq!(edits.len(), 2);
        for e in &edits {
            assert_eq!(e.kind.as_u16(), EDIT);
            assert_eq!(e.content, "Waiting for a free slot — 1 ahead of me.");
        }

        // Ten minutes since the last mention.
        r.adm.tick(r.at(600));
        let fx = r.adm.take_effects();
        let edits = submits(&fx);
        assert_eq!(edits.len(), 2);
        assert!(edits.iter().all(|e| e.content == TEXT_STILL_WAITING));

        // Granted: ⏳ off, replies deleted.
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 601));
        let fx = r.adm.take_effects();
        assert_eq!(
            reactions(&fx),
            vec![(ea.id.to_hex(), false), (eb.id.to_hex(), false)]
        );
        let deletes = submits(&fx);
        assert_eq!(deletes.len(), 2);
        for (d, target) in deletes.iter().zip(&posted) {
            assert_eq!(d.kind.as_u16(), DELETE);
            assert!(d
                .tags
                .iter()
                .any(|t| t.as_slice().get(1) == Some(&target.to_hex())));
        }
    }

    #[test]
    fn mention_touches_an_acknowledged_lease_and_resets_still_waiting() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        let later = batch_event(event("more", None));

        // Not yet acknowledged: nothing to touch.
        r.adm.ingress(&scope, &later, true, r.at(1));
        assert!(r.sent().is_empty());

        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":id,"position":0}),
            2
        ));
        r.adm.ingress(&scope, &later, false, r.at(3));
        assert!(r.sent().is_empty(), "only mentions touch");
        r.adm.ingress(&scope, &later, true, r.at(590));
        assert_eq!(r.sent(), vec![serde_json::json!({"op":"touch","lease":id})]);
        // The late event got ⏳ like the rest (the batch already shows it).
        let fx = r.adm.take_effects();
        assert!(reactions(&fx).contains(&(later.event.id.to_hex(), true)));

        // 10 min after the first batch, but only 20 s after the mention.
        r.adm.tick(r.at(610));
        let fx = r.adm.take_effects();
        let posts = submits(&fx);
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].content, "Waiting for a free slot — I'm next.");
    }

    #[test]
    fn expired_and_rejected_drop_the_batch_with_their_notice() {
        for (op, text) in [("expired", TEXT_EXPIRED), ("rejected", TEXT_REJECTED)] {
            let mut r = Rig::new(true);
            let scope = conversation();
            let ev = event("hi", None);
            let b = batch(&scope, vec![ev.clone()]);
            let id = r.acquire(&b);
            assert!(!r.reply(
                serde_json::json!({"op":"queued","lease":id,"position":3}),
                1
            ));
            r.adm.take_effects();

            assert!(
                r.reply(serde_json::json!({"op":op,"lease":id,"reason":"x"}), 2),
                "{op}"
            );
            let fx = r.adm.take_effects();
            assert_eq!(reactions(&fx), vec![(ev.id.to_hex(), false)], "{op}");
            let posts = submits(&fx);
            assert_eq!(posts.len(), 1, "{op}");
            assert_eq!(posts[0].content, text, "{op}");

            assert_eq!(r.adm.gate(&b, r.at(2)), Gate::Drop, "{op}");
            // A later batch in the scope starts over.
            let next = r.acquire(&b);
            assert_ne!(next, id, "{op}");
        }
    }

    #[test]
    fn expiry_after_a_posted_reply_edits_it() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":id,"position":3}),
            1
        ));
        r.adm.tick(r.at(31));
        let posted = submits(&r.adm.take_effects())[0].id;
        assert!(r.reply(serde_json::json!({"op":"expired","lease":id}), 3600));
        let fx = r.adm.take_effects();
        let edits = submits(&fx);
        assert_eq!(edits.len(), 1);
        assert_eq!(edits[0].kind.as_u16(), EDIT);
        assert_eq!(edits[0].content, TEXT_EXPIRED);
        assert!(edits[0]
            .tags
            .iter()
            .any(|t| t.as_slice().get(1) == Some(&posted.to_hex())));
    }

    #[test]
    fn lost_lease_stops_the_turn_once() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.run(&b, "turn-1");

        assert!(!r.reply(serde_json::json!({"op":"lost","lease":id}), 1));
        let fx = r.adm.take_effects();
        assert!(
            matches!(&fx[..], [Effect::Cancel(s), Effect::Submit(ev)] if *s == scope && ev.content == TEXT_LOST)
        );
        assert!(!r.reply(serde_json::json!({"op":"lost","lease":id}), 2));
        assert!(r.adm.take_effects().is_empty(), "stopped once");

        // Its result still releases the lease.
        r.adm.finished("turn-1", "cancelled");
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"release","lease":id,"reason":"cancelled"})]
        );
    }

    #[test]
    fn unconfirmed_lease_stops_the_turn_after_30s() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.run(&b, "turn-1");

        r.adm.tick(r.at(10));
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"heartbeat","leases":[id]})]
        );
        assert!(r.adm.take_effects().is_empty());
        assert!(!r.reply(serde_json::json!({"op":"heartbeat_ok","leases":[id]}), 25));
        r.adm.tick(r.at(50));
        assert!(r.adm.take_effects().is_empty(), "confirmed at 25 s");
        r.adm.tick(r.at(55));
        let fx = r.adm.take_effects();
        assert!(matches!(&fx[0], Effect::Cancel(s) if *s == scope));
        // A stopped turn is no longer heartbeated.
        r.sent();
        r.adm.tick(r.at(65));
        assert!(r.sent().is_empty());
    }

    #[test]
    fn reconnect_attaches_known_leases_and_asks_for_new_ones() {
        let mut r = Rig::new(true);
        let running = conversation();
        let queued = conversation();
        let fresh = conversation();
        let run_id = r.run(&batch(&running, vec![event("a", None)]), "turn-1");
        let q = batch(&queued, vec![event("b", None)]);
        let queued_id = r.acquire(&q);
        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":queued_id,"position":0}),
            1
        ));

        assert!(!r.adm.on_io(Io::Disconnected, r.at(2)));
        assert_eq!(
            r.adm.gate(&batch(&fresh, vec![event("c", None)]), r.at(2)),
            Gate::Hold
        );
        assert!(r.sent().is_empty());

        assert!(!r.adm.on_io(Io::Connected, r.at(3)));
        let sent = r.sent();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert_eq!(sent[0]["op"], "attach");
        let mut attached: Vec<&str> = sent[0]["leases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        attached.sort();
        let mut want = vec![run_id.as_str(), queued_id.as_str()];
        want.sort();
        assert_eq!(attached, want);
        assert_eq!(sent[1]["op"], "acquire");
        r.adm.take_effects();

        // The waiting lease was granted meanwhile; the running one is gone.
        assert!(r.reply(
            serde_json::json!({"op":"attached","held":[queued_id],"queued":[],"lost":[run_id]}),
            4
        ));
        assert_eq!(r.adm.gate(&q, r.at(4)), Gate::Dispatch);
        let fx = r.adm.take_effects();
        assert!(fx
            .iter()
            .any(|e| matches!(e, Effect::Cancel(s) if *s == running)));
    }

    #[test]
    fn lost_while_waiting_asks_again() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 1));
        assert!(!r.reply(serde_json::json!({"op":"lost","lease":id}), 2));
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"acquire","lease":id})]
        );
        assert_eq!(r.adm.gate(&b, r.at(2)), Gate::Hold);
    }

    #[test]
    fn leases_are_given_back_on_every_exit_path() {
        let mut r = Rig::new(true);
        let a = conversation();
        let id_a = r.acquire(&batch(&a, vec![event("a", None)]));
        r.adm.channel_dropped(a.channel_id());
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"release","lease":id_a,"reason":"cancelled"})]
        );

        // Left the queue another way: released and tidied.
        let b = conversation();
        let ev = event("b", None);
        let id_b = r.acquire(&batch(&b, vec![ev.clone()]));
        assert!(!r.reply(
            serde_json::json!({"op":"queued","lease":id_b,"position":0}),
            1
        ));
        r.adm.take_effects();
        r.adm.retain_waiting(|s| *s != b);
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"release","lease":id_b,"reason":"cancelled"})]
        );
        assert_eq!(
            reactions(&r.adm.take_effects()),
            vec![(ev.id.to_hex(), false)]
        );
        r.adm.retain_waiting(|_| false);
        assert!(r.sent().is_empty());

        // A turn that vanished without a result (a task panic) next to a
        // sibling that still runs: nothing confirmed its worker stopped, so
        // its lease is abandoned (no release, no heartbeat) for the
        // controller to fence, while the sibling keeps heartbeating.
        let c = conversation();
        let id_c = r.run(&batch(&c, vec![event("c", None)]), "turn-c");
        let s = conversation();
        let id_s = r.run(&batch(&s, vec![event("s", None)]), "turn-s");
        r.adm.reap(|t| t == "turn-c" || t == "turn-s");
        assert!(r.sent().is_empty(), "still running");
        r.adm.reap(|t| t == "turn-s");
        assert!(r.sent().is_empty(), "a panicked turn releases nothing");
        r.adm.tick(r.at(10));
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"heartbeat","leases":[id_s]})]
        );
        assert_ne!(id_c, id_s);
        r.adm.finished("turn-s", "done");
        r.sent();

        // Shutdown.
        let d = conversation();
        let id_d = r.run(&batch(&d, vec![event("d", None)]), "turn-d");
        let e = conversation();
        let id_e = r.acquire(&batch(&e, vec![event("e", None)]));
        r.adm.release_waiting("cancelled");
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"release","lease":id_e,"reason":"cancelled"})],
            "a running turn keeps its lease until its worker stops"
        );
        r.adm.finished("turn-d", "cancelled");
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"release","lease":id_d,"reason":"cancelled"})]
        );
    }

    fn release(id: &str, reason: &str) -> Value {
        serde_json::json!({"op":"release","lease":id,"reason":reason})
    }

    #[test]
    fn release_during_disconnect_is_replayed_until_acknowledged() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let id = r.run(&batch(&scope, vec![event("hi", None)]), "turn-1");

        // Finished while disconnected: nothing can be written yet.
        assert!(!r.adm.on_io(Io::Disconnected, r.at(1)));
        r.adm.finished("turn-1", "done");
        assert!(r.sent().is_empty());
        assert!(r.adm.has_outstanding_releases());

        // Reconnect: the release goes first, and the lease is not attached.
        assert!(!r.adm.on_io(Io::Connected, r.at(2)));
        assert_eq!(r.sent(), vec![release(&id, "done")]);
        assert!(!r.reply(serde_json::json!({"op":"released","lease":id}), 3));
        assert!(!r.adm.has_outstanding_releases());
        assert!(!r.adm.on_io(Io::Disconnected, r.at(4)));
        assert!(!r.adm.on_io(Io::Connected, r.at(5)));
        assert!(r.sent().is_empty(), "acknowledged: never sent again");
    }

    #[test]
    fn the_release_backlog_never_drops_an_obligation() {
        let mut r = Rig::new(true);
        let held = conversation();
        let held_id = r.run(&batch(&held, vec![event("held", None)]), "turn-held");

        // Many acknowledged waiting leases, each in its own channel.
        let mut waiting = Vec::new();
        for _ in 0..MAX_OUTSTANDING_RELEASES + 5 {
            let scope = conversation();
            let id = r.acquire(&batch(&scope, vec![event("w", None)]));
            assert!(!r.reply(
                serde_json::json!({"op":"queued","lease":id,"position":0}),
                0
            ));
            waiting.push((scope, id));
        }
        r.adm.take_effects();

        // The held turn finishes during a disconnect, then every waiting
        // scope is cancelled: the backlog crosses the bound.
        assert!(!r.adm.on_io(Io::Disconnected, r.at(1)));
        r.adm.finished("turn-held", "done");
        for (scope, _) in &waiting {
            r.adm.channel_dropped(scope.channel_id());
        }
        // A lease never asked for (created while disconnected) needs none.
        let unasked = conversation();
        assert_eq!(
            r.adm
                .gate(&batch(&unasked, vec![event("u", None)]), r.at(1)),
            Gate::Hold
        );
        r.adm.channel_dropped(unasked.channel_id());
        r.adm.take_effects();

        assert!(!r.adm.on_io(Io::Connected, r.at(2)));
        let sent = r.sent();
        assert_eq!(
            sent.len(),
            MAX_OUTSTANDING_RELEASES + 6,
            "every obligation replayed, nothing else"
        );
        assert_eq!(
            sent[0],
            release(&held_id, "done"),
            "the oldest one included"
        );
        assert!(sent.iter().all(|l| l["op"] == "release"));

        // Over the bound: a new batch is held without asking.
        let fresh = conversation();
        let b = batch(&fresh, vec![event("f", None)]);
        assert_eq!(r.adm.gate(&b, r.at(3)), Gate::Hold);
        assert!(r.sent().is_empty(), "backpressure: no new acquire");

        // Acknowledgements bring the backlog under the bound: it is asked for.
        assert!(!r.reply(serde_json::json!({"op":"released","lease":held_id}), 4));
        assert!(r.sent().is_empty(), "still at the bound");
        // 1 + 1029 outstanding: six more bring it to 1023.
        for (_, id) in waiting.iter().take(5) {
            r.reply(serde_json::json!({"op":"released","lease":id}), 4);
        }
        assert!(r.sent().is_empty(), "1024 outstanding is still the bound");
        r.reply(serde_json::json!({"op":"released","lease":waiting[5].1}), 4);
        let sent = r.sent();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["op"], "acquire");
    }

    #[test]
    fn release_delivered_but_unacknowledged_is_sent_again() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let id = r.run(&batch(&scope, vec![event("hi", None)]), "turn-1");
        r.adm.finished("turn-1", "error");
        assert_eq!(r.sent(), vec![release(&id, "error")]);

        // The connection drops before `released` arrives.
        assert!(!r.adm.on_io(Io::Disconnected, r.at(1)));
        assert!(!r.adm.on_io(Io::Connected, r.at(2)));
        assert_eq!(r.sent(), vec![release(&id, "error")]);
        assert!(!r.adm.on_io(Io::Disconnected, r.at(3)));
        assert!(!r.adm.on_io(Io::Connected, r.at(4)));
        assert_eq!(r.sent(), vec![release(&id, "error")], "until acknowledged");
        assert!(!r.reply(serde_json::json!({"op":"released","lease":id}), 5));
        assert!(!r.adm.has_outstanding_releases());
    }

    #[test]
    fn a_grant_from_an_earlier_connection_waits_for_attach() {
        for answer in ["held", "lost"] {
            let mut r = Rig::new(true);
            let scope = conversation();
            let b = batch(&scope, vec![event("hi", None)]);
            let id = r.acquire(&b);
            assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 1));
            assert_eq!(r.adm.gate(&b, r.at(1)), Gate::Dispatch);

            assert!(!r.adm.on_io(Io::Disconnected, r.at(2)));
            assert!(!r.adm.on_io(Io::Connected, r.at(3)));
            assert_eq!(
                r.sent(),
                vec![serde_json::json!({"op":"attach","leases":[id]})]
            );
            // A worker frees up before the attach reply.
            assert_eq!(r.adm.gate(&b, r.at(3)), Gate::Hold, "{answer}");

            let reply = match answer {
                "held" => serde_json::json!({"op":"attached","held":[id],"queued":[],"lost":[]}),
                _ => serde_json::json!({"op":"attached","held":[],"queued":[],"lost":[id]}),
            };
            let wake = r.reply(reply, 4);
            if answer == "held" {
                assert!(wake);
                assert_eq!(r.adm.gate(&b, r.at(4)), Gate::Dispatch);
            } else {
                assert_eq!(r.adm.gate(&b, r.at(4)), Gate::Hold);
                assert_eq!(
                    r.sent(),
                    vec![serde_json::json!({"op":"acquire","lease":id})]
                );
            }
        }
    }

    #[test]
    fn an_unconfirmed_grant_goes_stale_and_is_asked_for_again() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 0));

        // The controller goes silent while no worker is free.
        r.adm.tick(r.at(10));
        r.adm.tick(r.at(20));
        r.sent();
        assert_eq!(r.adm.gate(&b, r.at(29)), Gate::Dispatch);
        assert_eq!(
            r.adm.gate(&b, r.at(30)),
            Gate::Hold,
            "no grant older than 30 s"
        );
        r.adm.tick(r.at(30));
        let sent = r.sent();
        assert!(
            sent.contains(&serde_json::json!({"op":"acquire","lease":id})),
            "{sent:?}"
        );
        assert_eq!(r.adm.gate(&b, r.at(31)), Gate::Hold);
        // Asked once, not on every tick.
        r.adm.tick(r.at(40));
        assert!(
            !r.sent().iter().any(|l| l["op"] == "acquire"),
            "a re-ask is not repeated"
        );

        // The controller answers again: dispatchable.
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 32));
        assert_eq!(r.adm.gate(&b, r.at(32)), Gate::Dispatch);
    }

    #[test]
    fn heartbeat_ok_keeps_an_unclaimed_grant_fresh() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 0));
        assert!(!r.reply(serde_json::json!({"op":"heartbeat_ok","leases":[id]}), 25));
        assert_eq!(r.adm.gate(&b, r.at(50)), Gate::Dispatch);
    }

    #[test]
    fn dispatch_keeps_the_last_real_acknowledgement() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 0));
        // Claimed at 25 s: the turn has 5 s, not 30, before it must be
        // confirmed.
        assert_eq!(r.adm.gate(&b, r.at(25)), Gate::Dispatch);
        r.adm.dispatched(&scope, "turn-1");
        r.adm.take_effects();
        r.adm.tick(r.at(30));
        let fx = r.adm.take_effects();
        assert!(matches!(&fx[0], Effect::Cancel(s) if *s == scope), "{fx:?}");
    }

    #[test]
    fn attach_and_heartbeat_name_at_most_16_leases_per_line() {
        let mut r = Rig::new(true);
        let mut ids = Vec::new();
        for _ in 0..17 {
            let b = batch(&conversation(), vec![event("hi", None)]);
            let id = r.acquire(&b);
            assert!(!r.reply(
                serde_json::json!({"op":"queued","lease":id,"position":0}),
                0
            ));
            ids.push(id);
        }
        assert!(!r.adm.on_io(Io::Disconnected, r.at(1)));
        assert!(!r.adm.on_io(Io::Connected, r.at(2)));
        let sent = r.sent();
        assert_eq!(sent.len(), 2, "{sent:?}");
        let mut attached = Vec::new();
        for line in &sent {
            assert_eq!(line["op"], "attach");
            let leases = line["leases"].as_array().unwrap();
            assert!(leases.len() <= 16);
            attached.extend(leases.iter().map(|v| v.as_str().unwrap().to_string()));
        }
        attached.sort();
        ids.sort();
        assert_eq!(attached, ids);

        // Every lease granted: the heartbeat is chunked the same way.
        for id in &ids {
            r.reply(serde_json::json!({"op":"granted","lease":id}), 3);
        }
        r.adm.tick(r.at(10));
        let sent = r.sent();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert!(sent
            .iter()
            .all(|l| l["op"] == "heartbeat" && l["leases"].as_array().unwrap().len() <= 16));
    }

    #[test]
    fn granted_but_unclaimed_lease_is_heartbeated() {
        let mut r = Rig::new(true);
        let scope = conversation();
        let b = batch(&scope, vec![event("hi", None)]);
        let id = r.acquire(&b);
        assert!(r.reply(serde_json::json!({"op":"granted","lease":id}), 1));
        r.adm.tick(r.at(10));
        assert_eq!(
            r.sent(),
            vec![serde_json::json!({"op":"heartbeat","leases":[id]})]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn io_task_frames_lines_and_reconnects() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slots.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let tx = spawn_io(path.clone(), ev_tx);
        let wait = Duration::from_secs(10);

        let (conn, _) = tokio::time::timeout(wait, listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tokio::time::timeout(wait, ev_rx.recv()).await.unwrap(),
            Some(Io::Connected)
        );
        let (read, mut write) = conn.into_split();
        let mut lines = BufReader::new(read).lines();

        tx.send(r#"{"op":"acquire","lease":"l1"}"#.to_string())
            .unwrap();
        let got = tokio::time::timeout(wait, lines.next_line())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.as_deref(), Some(r#"{"op":"acquire","lease":"l1"}"#));

        write
            .write_all(b"not json\n{\"op\":\"granted\",\"lease\":\"l1\"}\n")
            .await
            .unwrap();
        let m = tokio::time::timeout(wait, ev_rx.recv()).await.unwrap();
        assert_eq!(
            m,
            Some(Io::Msg(Message {
                op: "granted".into(),
                lease: Some("l1".into()),
                ..Message::default()
            }))
        );

        drop(lines);
        drop(write);
        assert_eq!(
            tokio::time::timeout(wait, ev_rx.recv()).await.unwrap(),
            Some(Io::Disconnected)
        );
        // Written while disconnected: dropped, never delivered later.
        tx.send(r#"{"op":"touch","lease":"stale"}"#.to_string())
            .unwrap();

        let (conn, _) = tokio::time::timeout(wait, listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tokio::time::timeout(wait, ev_rx.recv()).await.unwrap(),
            Some(Io::Connected)
        );
        let (read, _write) = conn.into_split();
        let mut lines = BufReader::new(read).lines();
        tx.send(r#"{"op":"attach","leases":["l1"]}"#.to_string())
            .unwrap();
        let got = tokio::time::timeout(wait, lines.next_line())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.as_deref(), Some(r#"{"op":"attach","leases":["l1"]}"#));

        // Dropping the sender ends the task.
        drop(tx);
        assert_eq!(
            tokio::time::timeout(wait, ev_rx.recv()).await.unwrap(),
            None
        );
    }

    #[test]
    fn requests_serialize_without_absent_fields() {
        let line = Request {
            op: "release",
            lease: Some("x"),
            leases: None,
            reason: Some("done"),
        }
        .line();
        assert_eq!(line, r#"{"op":"release","lease":"x","reason":"done"}"#);
        assert_eq!(waiting_text(None), "Waiting for a free slot.");
        assert_eq!(waiting_text(Some(0)), "Waiting for a free slot — I'm next.");
        assert_eq!(waiting_text(Some(1)), "Waiting for a free slot — 1 ahead of me.");
    }
}
