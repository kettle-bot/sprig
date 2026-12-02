//! Fixed fallback reply for a turn that ended without replying to a person.
//!
//! An agent can publish to Buzz only through a tool. When a turn ends normally
//! (`end_turn`) without starting a single tool call, it published nothing, and
//! a person who mentioned or messaged the agent directly is left waiting with
//! no signal at all. For that case only, the harness posts one fixed sentence,
//! [`FALLBACK_TEXT`], in the trigger's thread and mentions its author.
//!
//! The fallback never repeats or summarises the model's own unsent text: that
//! text was not written for publication and can carry private context. Turns
//! that started any tool call, were cancelled, or failed keep their existing
//! handling: a tool call may already have done or published work.
//!
//! Each fallback carries a [`FALLBACK_TAG`] tag naming the event it answers.
//! Before posting, the harness looks for its own fallback for that event, so a
//! redelivered trigger is answered at most once. A publish whose result is
//! unknown is checked by event id before it is sent again.

use std::time::Duration;

use nostr::{Alphabet, Event, EventId, Filter, Kind, SingleLetterTag, Timestamp};
use uuid::Uuid;

use crate::queue::{BatchEvent, FlushBatch};
use crate::relay::RestClient;

/// The only text a fallback ever carries.
pub(crate) const FALLBACK_TEXT: &str =
    "I didn't produce a reply to your request. Could you try again?";

/// Tag naming the event a fallback answers: `["reply-fallback", <event id>]`.
pub(crate) const FALLBACK_TAG: &str = "reply-fallback";

/// Publish attempts per fallback, including the first.
const PUBLISH_ATTEMPTS: u32 = 3;
/// Bound on each relay call made while posting a fallback.
const RELAY_CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause before a reconciliation and resend; doubled for each later attempt.
const RETRY_BASE_DELAY: Duration = Duration::from_millis(500);
/// Agent-authored messages read when checking for an earlier fallback.
const LOOKUP_LIMIT: usize = 500;

/// Message kinds a person writes to talk to an agent.
const MESSAGE_KINDS: [u16; 2] = [
    buzz_core::kind::KIND_STREAM_MESSAGE as u16,
    buzz_core::kind::KIND_STREAM_MESSAGE_V2 as u16,
];

/// What happened to one fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FallbackOutcome {
    /// Posted now, or found on the relay after an unknown publish result.
    Posted(String),
    /// An earlier fallback for this trigger is already on the relay.
    AlreadyPosted,
    /// Could not confirm the relay state or publish; nothing more is tried.
    Failed(String),
}

/// Whether a turn that ended this way owes anyone a fallback at all.
///
/// Only a natural `end_turn` with zero tool calls qualifies. A turn that
/// started a tool call may have published or done work, so it is never
/// answered automatically.
pub(crate) fn turn_is_silent(stop_reason: &crate::acp::StopReason, tool_calls: u32) -> bool {
    matches!(stop_reason, crate::acp::StopReason::EndTurn) && tool_calls == 0
}

/// Events in `batch` that a silent turn leaves unanswered, one per thread.
///
/// An event is owed a reply when a person wrote it (no NIP-OA `auth` tag, so
/// not an agent; not this agent) as a message, and it either mentions this
/// agent or arrives in a DM. Every event in the batch already passed the
/// harness's author gate (`respond_to` and its allowlist). Several such events
/// in one thread get one fallback, answering the newest.
pub(crate) fn owed_replies<'a>(
    batch: &'a FlushBatch,
    agent_pubkey_hex: &str,
    is_dm: bool,
) -> Vec<&'a BatchEvent> {
    let mut owed: Vec<&BatchEvent> = Vec::new();
    for be in batch.cancelled_events.iter().chain(batch.events.iter()) {
        if !is_owed_reply(&be.event, agent_pubkey_hex, is_dm) {
            continue;
        }
        let thread = be.reply_thread();
        match owed.iter_mut().find(|o| o.reply_thread() == thread) {
            Some(slot) if slot.event.created_at <= be.event.created_at => *slot = be,
            Some(_) => {}
            None => owed.push(be),
        }
    }
    owed
}

fn is_owed_reply(event: &Event, agent_pubkey_hex: &str, is_dm: bool) -> bool {
    let kind = event.kind.as_u16();
    if !MESSAGE_KINDS.contains(&kind) {
        return false;
    }
    if event.pubkey.to_hex() == agent_pubkey_hex {
        return false;
    }
    let fields = |tag: &nostr::Tag| -> (Option<String>, Option<String>) {
        let s = tag.as_slice();
        (s.first().cloned(), s.get(1).cloned())
    };
    // NIP-OA: agents attest their owner on every event; people do not.
    if event
        .tags
        .iter()
        .any(|tag| fields(tag).0.as_deref() == Some("auth"))
    {
        return false;
    }
    is_dm
        || event.tags.iter().any(|tag| {
            let (name, value) = fields(tag);
            name.as_deref() == Some("p") && value.as_deref() == Some(agent_pubkey_hex)
        })
}

/// Build the signed fallback for `trigger`.
///
/// It replies in the trigger's thread, as the agent's own replies do: a
/// threaded trigger's root, or the trigger itself when it is top level. A
/// top-level DM is answered at the top level. It mentions the trigger's
/// author and names the trigger in a [`FALLBACK_TAG`] tag.
pub(crate) fn build_fallback_event(
    keys: &nostr::Keys,
    channel_id: Uuid,
    trigger: &BatchEvent,
    is_dm: bool,
) -> Result<Event, String> {
    let thread_tags = trigger.routing_thread_tags();
    let root = match (thread_tags.root_event_id, is_dm) {
        (Some(root), _) => Some(root),
        (None, false) => Some(trigger.routing_event_id()),
        (None, true) => None,
    };
    let thread_ref = root
        .map(|root| {
            EventId::from_hex(&root)
                .map(|id| buzz_sdk::ThreadRef {
                    root_event_id: id,
                    parent_event_id: id,
                })
                .map_err(|e| format!("invalid thread root {root}: {e}"))
        })
        .transpose()?;
    let author = trigger.event.pubkey.to_hex();
    let trigger_id = trigger.routing_event_id();
    let marker = nostr::Tag::parse([FALLBACK_TAG, trigger_id.as_str()])
        .map_err(|e| format!("fallback tag: {e}"))?;
    buzz_sdk::build_message(
        channel_id,
        FALLBACK_TEXT,
        thread_ref.as_ref(),
        &[author.as_str()],
        false,
        &[],
        &[],
    )
    .map_err(|e| format!("build: {e}"))?
    .tag(marker)
    .sign_with_keys(keys)
    .map_err(|e| format!("sign: {e}"))
}

/// Post the fallback for `trigger` unless one is already on the relay.
///
/// Fails closed: when the relay cannot be read, nothing is posted. When a
/// publish result is lost, the same signed event is looked up by id and sent
/// again only if the relay does not have it, at most [`PUBLISH_ATTEMPTS`]
/// times in all.
pub(crate) async fn deliver_fallback(
    rest: &RestClient,
    channel_id: Uuid,
    trigger: &BatchEvent,
    is_dm: bool,
) -> FallbackOutcome {
    let trigger_id = trigger.routing_event_id();
    match earlier_fallback_exists(rest, channel_id, &trigger_id, trigger.event.created_at).await {
        Ok(true) => return FallbackOutcome::AlreadyPosted,
        Ok(false) => {}
        Err(e) => return FallbackOutcome::Failed(format!("lookup: {e}")),
    }
    let event = match build_fallback_event(&rest.keys, channel_id, trigger, is_dm) {
        Ok(event) => event,
        Err(e) => return FallbackOutcome::Failed(e),
    };
    let id = event.id.to_hex();
    let mut last_error = String::new();
    for attempt in 0..PUBLISH_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(RETRY_BASE_DELAY * 2u32.pow(attempt - 1)).await;
            match event_exists(rest, &event.id).await {
                Ok(true) => return FallbackOutcome::Posted(id),
                Ok(false) => {}
                // Unknown again: sending the same id twice cannot duplicate
                // the message, so keep going.
                Err(e) => tracing::debug!(
                    target: "pool::reply_fallback",
                    fallback = %id,
                    "reconcile before resend failed: {e}"
                ),
            }
        }
        match tokio::time::timeout(RELAY_CALL_TIMEOUT, rest.submit_event(&event)).await {
            Ok(Ok(_)) => return FallbackOutcome::Posted(id),
            Ok(Err(e)) => last_error = format!("publish: {e}"),
            Err(_) => last_error = "publish timed out".into(),
        }
    }
    match event_exists(rest, &event.id).await {
        Ok(true) => FallbackOutcome::Posted(id),
        _ => FallbackOutcome::Failed(last_error),
    }
}

/// Post every fallback a silent turn owes. Logs each outcome.
pub(crate) async fn deliver_fallbacks(
    rest: &RestClient,
    channel_id: Uuid,
    triggers: Vec<BatchEvent>,
    is_dm: bool,
) -> Vec<FallbackOutcome> {
    let mut outcomes = Vec::with_capacity(triggers.len());
    for trigger in &triggers {
        let outcome = deliver_fallback(rest, channel_id, trigger, is_dm).await;
        let trigger_id = trigger.routing_event_id();
        match &outcome {
            FallbackOutcome::Posted(id) => tracing::warn!(
                target: "pool::reply_fallback",
                channel = %channel_id,
                trigger = %trigger_id,
                fallback = %id,
                "turn ended without a reply; posted the fixed fallback"
            ),
            FallbackOutcome::AlreadyPosted => tracing::info!(
                target: "pool::reply_fallback",
                channel = %channel_id,
                trigger = %trigger_id,
                "turn ended without a reply; fallback already posted earlier"
            ),
            FallbackOutcome::Failed(e) => tracing::error!(
                target: "pool::reply_fallback",
                channel = %channel_id,
                trigger = %trigger_id,
                "turn ended without a reply and the fallback could not be posted: {e}"
            ),
        }
        outcomes.push(outcome);
    }
    outcomes
}

async fn earlier_fallback_exists(
    rest: &RestClient,
    channel_id: Uuid,
    trigger_id: &str,
    since: Timestamp,
) -> Result<bool, String> {
    let filter = Filter::new()
        .kinds(MESSAGE_KINDS.map(Kind::from))
        .author(rest.keys.public_key())
        .custom_tags(
            SingleLetterTag::lowercase(Alphabet::H),
            [channel_id.to_string()],
        )
        .since(since)
        .limit(LOOKUP_LIMIT);
    let events = query(rest, filter).await?;
    if events.len() >= LOOKUP_LIMIT {
        return Err(format!(
            "more than {LOOKUP_LIMIT} agent messages since the trigger"
        ));
    }
    Ok(events.iter().any(|ev| is_fallback_for(ev, trigger_id)))
}

async fn event_exists(rest: &RestClient, id: &EventId) -> Result<bool, String> {
    let filter = Filter::new().id(*id).limit(1);
    let events = query(rest, filter).await?;
    let hex = id.to_hex();
    Ok(events
        .iter()
        .any(|ev| ev.get("id").and_then(serde_json::Value::as_str) == Some(hex.as_str())))
}

async fn query(rest: &RestClient, filter: Filter) -> Result<Vec<serde_json::Value>, String> {
    match tokio::time::timeout(RELAY_CALL_TIMEOUT, rest.query(&[filter])).await {
        Ok(Ok(serde_json::Value::Array(events))) => Ok(events),
        Ok(Ok(_)) => Err("query response is not an array".into()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("query timed out".into()),
    }
}

fn is_fallback_for(event: &serde_json::Value, trigger_id: &str) -> bool {
    event
        .get("tags")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|tags| {
            tags.iter().any(|tag| {
                let fields = tag.as_array();
                let field = |i: usize| {
                    fields
                        .and_then(|f| f.get(i))
                        .and_then(serde_json::Value::as_str)
                };
                field(0) == Some(FALLBACK_TAG) && field(1) == Some(trigger_id)
            })
        })
}

/// Clone the owed triggers out of `batch` so the post can run after the turn
/// hands its agent back.
pub(crate) fn owed_reply_events(
    batch: &FlushBatch,
    agent_pubkey_hex: &str,
    is_dm: bool,
) -> Vec<BatchEvent> {
    owed_replies(batch, agent_pubkey_hex, is_dm)
        .into_iter()
        .cloned()
        .collect()
}

/// In-process relay for fallback tests: stores events submitted to
/// `POST /events` (deduplicated by id, as a relay does) and answers
/// `POST /query` from them.
#[cfg(test)]
pub(crate) mod fake_relay {
    use std::sync::{Arc, Mutex};

    use axum::{extract::State, http::StatusCode, routing::post, Json, Router};
    use serde_json::Value;

    #[derive(Default)]
    pub(crate) struct Inner {
        pub(crate) events: Vec<Value>,
        pub(crate) publishes: usize,
        /// Store the next N published events but answer with an error, as
        /// when the relay accepted an event and its acknowledgement was lost.
        pub(crate) lose_acks: usize,
        /// Answer every query with an error.
        pub(crate) fail_queries: bool,
    }

    #[derive(Clone, Default)]
    pub(crate) struct FakeRelay(pub(crate) Arc<Mutex<Inner>>);

    impl FakeRelay {
        pub(crate) async fn start() -> (Self, String) {
            let relay = Self::default();
            let app = Router::new()
                .route("/events", post(publish))
                .route("/query", post(query))
                .with_state(relay.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            (relay, url)
        }

        pub(crate) fn with<R>(&self, f: impl FnOnce(&mut Inner) -> R) -> R {
            f(&mut self.0.lock().unwrap())
        }

        pub(crate) fn events(&self) -> Vec<Value> {
            self.with(|r| r.events.clone())
        }
    }

    async fn publish(
        State(relay): State<FakeRelay>,
        Json(event): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        relay.with(|r| {
            r.publishes += 1;
            if !r.events.iter().any(|e| e["id"] == event["id"]) {
                r.events.push(event.clone());
            }
            if r.lose_acks > 0 {
                r.lose_acks -= 1;
                return (StatusCode::BAD_REQUEST, Json(Value::Null));
            }
            (
                StatusCode::OK,
                Json(serde_json::json!({"event_id": event["id"], "accepted": true})),
            )
        })
    }

    fn matches(filter: &Value, event: &Value) -> bool {
        let any_of = |key: &str, value: &Value| {
            filter
                .get(key)
                .and_then(Value::as_array)
                .is_none_or(|allowed| allowed.contains(value))
        };
        let h = event["tags"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|t| t[0] == "h")
            .map(|t| t[1].clone())
            .collect::<Vec<_>>();
        any_of("ids", &event["id"])
            && any_of("authors", &event["pubkey"])
            && any_of("kinds", &event["kind"])
            && filter
                .get("since")
                .and_then(Value::as_u64)
                .is_none_or(|since| event["created_at"].as_u64() >= Some(since))
            && filter
                .get("#h")
                .and_then(Value::as_array)
                .is_none_or(|allowed| h.iter().any(|v| allowed.contains(v)))
    }

    async fn query(
        State(relay): State<FakeRelay>,
        Json(filters): Json<Vec<Value>>,
    ) -> (StatusCode, Json<Value>) {
        relay.with(|r| {
            if r.fail_queries {
                return (StatusCode::BAD_REQUEST, Json(Value::Null));
            }
            let hits: Vec<Value> = r
                .events
                .iter()
                .filter(|e| filters.iter().any(|f| matches(f, e)))
                .cloned()
                .collect();
            (StatusCode::OK, Json(Value::Array(hits)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::fake_relay::FakeRelay;
    use super::*;
    use crate::acp::StopReason;
    use crate::scope::SessionScope;
    use nostr::{EventBuilder, Keys, Tag};

    fn message(keys: &Keys, channel: Uuid, text: &str, tags: Vec<Tag>) -> BatchEvent {
        let mut all = vec![Tag::parse(["h", &channel.to_string()]).unwrap()];
        all.extend(tags);
        BatchEvent {
            event: EventBuilder::new(Kind::Custom(9), text)
                .tags(all)
                .sign_with_keys(keys)
                .unwrap(),
            prompt_tag: "test".into(),
            received_at: std::time::Instant::now(),
            edit: None,
        }
    }

    fn p(pubkey: &str) -> Tag {
        Tag::parse(["p", pubkey]).unwrap()
    }

    fn batch(channel_id: Uuid, events: Vec<BatchEvent>) -> FlushBatch {
        FlushBatch {
            channel_id,
            scope: SessionScope::Conversation { channel_id },
            events,
            cancelled_events: vec![],
            cancel_reason: None,
        }
    }

    fn rest(keys: &Keys, base_url: String) -> RestClient {
        RestClient {
            http: reqwest::Client::new(),
            base_url,
            keys: keys.clone(),
            auth_tag_json: None,
        }
    }

    fn tag_values<'a>(event: &'a Value, name: &str) -> Vec<&'a str> {
        event["tags"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t[0] == name)
            .filter_map(|t| t[1].as_str())
            .collect()
    }

    use serde_json::Value;

    #[test]
    fn only_a_natural_end_turn_without_tool_calls_is_silent() {
        assert!(turn_is_silent(&StopReason::EndTurn, 0));
        // A tool call may already have replied or done work.
        assert!(!turn_is_silent(&StopReason::EndTurn, 1));
        for stop in [
            StopReason::Cancelled,
            StopReason::MaxTokens,
            StopReason::MaxTurnRequests,
            StopReason::Refusal,
        ] {
            assert!(!turn_is_silent(&stop, 0), "{stop:?}");
        }
    }

    #[test]
    fn owed_replies_cover_people_who_mention_or_dm_the_agent() {
        let agent = Keys::generate();
        let agent_hex = agent.public_key().to_hex();
        let person = Keys::generate();
        let channel = Uuid::new_v4();
        let mention = message(&person, channel, "@agent hi", vec![p(&agent_hex)]);
        let ambient = message(&person, channel, "talking to the room", vec![]);
        let other_agent = message(
            &Keys::generate(),
            channel,
            "@agent from a teammate agent",
            vec![
                p(&agent_hex),
                Tag::parse(["auth", &"ab".repeat(32), "", &"cd".repeat(64)]).unwrap(),
            ],
        );
        let own = message(&agent, channel, "my own message", vec![p(&agent_hex)]);
        let reaction = BatchEvent {
            event: EventBuilder::new(Kind::Reaction, "+")
                .tags([p(&agent_hex)])
                .sign_with_keys(&person)
                .unwrap(),
            ..mention.clone()
        };

        let cases: [(&BatchEvent, bool, bool); 10] = [
            (&mention, false, true),
            (&mention, true, true),
            // A deliberate skip of chatter nobody addressed to the agent.
            (&ambient, false, false),
            (&ambient, true, true),
            (&other_agent, false, false),
            (&other_agent, true, false),
            (&own, false, false),
            (&own, true, false),
            (&reaction, false, false),
            (&reaction, true, false),
        ];
        for (event, is_dm, owed) in cases {
            let b = batch(channel, vec![event.clone()]);
            assert_eq!(
                owed_replies(&b, &agent_hex, is_dm).len(),
                usize::from(owed),
                "{} dm={is_dm}",
                event.event.content
            );
        }
    }

    #[test]
    fn one_fallback_per_thread_answers_the_newest_request() {
        let agent_hex = Keys::generate().public_key().to_hex();
        let channel = Uuid::new_v4();
        let alice = Keys::generate();
        let bob = Keys::generate();
        let root = "ab".repeat(32);
        let in_thread = |keys: &Keys, text: &str| {
            message(
                keys,
                channel,
                text,
                vec![
                    p(&agent_hex),
                    Tag::parse(["e", &root, "", "root"]).unwrap(),
                    Tag::parse(["e", &root, "", "reply"]).unwrap(),
                ],
            )
        };
        let first = in_thread(&alice, "first");
        let mut second = in_thread(&bob, "second");
        second.event = EventBuilder::new(Kind::Custom(9), "second")
            .tags(second.event.tags.clone())
            .custom_created_at(first.event.created_at + 5)
            .sign_with_keys(&bob)
            .unwrap();
        let top_level = message(&alice, channel, "elsewhere", vec![p(&agent_hex)]);
        let mut b = batch(channel, vec![second.clone(), top_level.clone()]);
        b.cancelled_events = vec![first];
        let owed: Vec<String> = owed_replies(&b, &agent_hex, false)
            .into_iter()
            .map(|e| e.event.content.clone())
            .collect();
        assert_eq!(owed, ["second", "elsewhere"]);
    }

    #[tokio::test]
    async fn fallback_is_the_fixed_sentence_in_the_requesters_thread() {
        let (relay, url) = FakeRelay::start().await;
        let agent = Keys::generate();
        let person = Keys::generate();
        let channel = Uuid::new_v4();
        let trigger = message(
            &person,
            channel,
            "@agent help",
            vec![p(&agent.public_key().to_hex())],
        );
        let trigger_id = trigger.event.id.to_hex();

        let outcome = deliver_fallback(&rest(&agent, url), channel, &trigger, false).await;

        let events = relay.events();
        assert_eq!(events.len(), 1);
        let posted = &events[0];
        assert_eq!(
            outcome,
            FallbackOutcome::Posted(posted["id"].as_str().unwrap().into())
        );
        assert_eq!(posted["content"], FALLBACK_TEXT);
        assert_eq!(posted["kind"], 9);
        assert_eq!(posted["pubkey"], agent.public_key().to_hex());
        assert_eq!(tag_values(posted, "h"), [channel.to_string()]);
        // A top-level request starts its own thread: a direct reply to it.
        let e_tags: Vec<&Value> = posted["tags"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t[0] == "e")
            .collect();
        assert_eq!(e_tags.len(), 1);
        assert_eq!(e_tags[0][1], trigger_id.as_str());
        assert_eq!(e_tags[0][3], "reply");
        assert_eq!(tag_values(posted, "p"), [person.public_key().to_hex()]);
        assert_eq!(tag_values(posted, FALLBACK_TAG), [trigger_id.as_str()]);
    }

    #[tokio::test]
    async fn top_level_dm_is_answered_at_the_top_level() {
        let (relay, url) = FakeRelay::start().await;
        let agent = Keys::generate();
        let channel = Uuid::new_v4();
        let trigger = message(&Keys::generate(), channel, "hello", vec![]);
        let outcome = deliver_fallback(&rest(&agent, url), channel, &trigger, true).await;
        assert!(matches!(outcome, FallbackOutcome::Posted(_)));
        assert!(tag_values(&relay.events()[0], "e").is_empty());
    }

    #[tokio::test]
    async fn redelivered_trigger_is_answered_once() {
        let (relay, url) = FakeRelay::start().await;
        let agent = Keys::generate();
        let channel = Uuid::new_v4();
        let trigger = message(
            &Keys::generate(),
            channel,
            "@agent",
            vec![p(&agent.public_key().to_hex())],
        );
        let rest = rest(&agent, url);

        assert!(matches!(
            deliver_fallback(&rest, channel, &trigger, false).await,
            FallbackOutcome::Posted(_)
        ));
        assert_eq!(
            deliver_fallback(&rest, channel, &trigger, false).await,
            FallbackOutcome::AlreadyPosted
        );
        assert_eq!(relay.events().len(), 1);
        assert_eq!(relay.with(|r| r.publishes), 1);
    }

    #[tokio::test]
    async fn lost_acknowledgement_is_reconciled_without_a_duplicate() {
        let (relay, url) = FakeRelay::start().await;
        relay.with(|r| r.lose_acks = 1);
        let agent = Keys::generate();
        let channel = Uuid::new_v4();
        let trigger = message(
            &Keys::generate(),
            channel,
            "@agent",
            vec![p(&agent.public_key().to_hex())],
        );

        let outcome = deliver_fallback(&rest(&agent, url), channel, &trigger, false).await;

        let events = relay.events();
        assert_eq!(events.len(), 1, "exactly one fallback on the relay");
        assert_eq!(
            outcome,
            FallbackOutcome::Posted(events[0]["id"].as_str().unwrap().into())
        );
        // Found by id after the lost acknowledgement; never sent a second time.
        assert_eq!(relay.with(|r| r.publishes), 1);
    }

    #[tokio::test]
    async fn unreadable_relay_posts_nothing() {
        let (relay, url) = FakeRelay::start().await;
        relay.with(|r| r.fail_queries = true);
        let agent = Keys::generate();
        let channel = Uuid::new_v4();
        let trigger = message(
            &Keys::generate(),
            channel,
            "@agent",
            vec![p(&agent.public_key().to_hex())],
        );

        let outcome = deliver_fallback(&rest(&agent, url), channel, &trigger, false).await;

        assert!(matches!(outcome, FallbackOutcome::Failed(_)), "{outcome:?}");
        assert_eq!(relay.with(|r| r.publishes), 0);
    }

    #[tokio::test]
    async fn another_requests_reply_or_fallback_does_not_answer_this_one() {
        let (relay, url) = FakeRelay::start().await;
        let agent = Keys::generate();
        let agent_hex = agent.public_key().to_hex();
        let channel = Uuid::new_v4();
        let alice = message(&Keys::generate(), channel, "@agent A", vec![p(&agent_hex)]);
        let bob = message(&Keys::generate(), channel, "@agent B", vec![p(&agent_hex)]);
        let rest = rest(&agent, url);
        // The agent's real reply to Bob, and a fallback for Bob, both land in
        // the channel after Alice's request.
        let reply_to_bob =
            buzz_sdk::build_message(channel, "answer for B", None, &[], false, &[], &[])
                .unwrap()
                .sign_with_keys(&agent)
                .unwrap();
        rest.submit_event(&reply_to_bob).await.unwrap();
        assert!(matches!(
            deliver_fallback(&rest, channel, &bob, false).await,
            FallbackOutcome::Posted(_)
        ));

        let outcome = deliver_fallback(&rest, channel, &alice, false).await;

        assert!(matches!(outcome, FallbackOutcome::Posted(_)), "{outcome:?}");
        let for_alice: Vec<Value> = relay
            .events()
            .into_iter()
            .filter(|e| tag_values(e, FALLBACK_TAG) == [alice.event.id.to_hex()])
            .collect();
        assert_eq!(for_alice.len(), 1);
    }
}
