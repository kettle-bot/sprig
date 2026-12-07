//! `buzz artifact` — generic NIP-AR (kind 45010) reads and writes.
//!
//! The command knows nothing about any client's content types. It reports raw
//! revisions; tag values are whatever writers set, so callers must verify
//! before trusting them.
//!
//! Output conventions follow the rest of the CLI: JSON on stdout, errors as
//! `{"error","message","retryable"}` on stderr. A write conflict exits 5 and
//! adds `expected` (the `prev` that was sent, or null on create) and
//! `current` (the readable head, or null).

use std::io::Read;
use std::time::Duration;

use nostr::{Event, EventBuilder, Kind, Tag};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::client::BuzzClient;
use crate::error::CliError;
use crate::ArtifactCmd;

/// NIP-AR revision kind.
const KIND: u16 = 45010;
/// Envelope tags owned by NIP-AR; `auth` is the injected NIP-OA tag.
const RESERVED_TAGS: [&str; 9] = [
    "ar", "d", "h", "type", "title", "op", "prev", "root", "auth",
];
/// Head reads after `publish` that saw a stale head before giving up.
const HEAD_READ_ATTEMPTS: u32 = 4;
const HEAD_READ_DELAY: Duration = Duration::from_millis(500);

pub async fn dispatch(cmd: ArtifactCmd, client: &BuzzClient) -> Result<(), CliError> {
    match cmd {
        ArtifactCmd::Get { id, revision } => {
            let item = cmd_get(client, &id, revision.as_deref()).await?;
            print_json(&item);
            Ok(())
        }
        ArtifactCmd::Query {
            artifact_type,
            channel,
            tag,
            limit,
            cursor,
            history,
            id,
        } => {
            let spec = QuerySpec::from_args(
                artifact_type,
                channel,
                tag,
                limit,
                cursor.as_deref(),
                history,
                id,
            )?;
            let page = run_query(client, &spec).await?;
            print_json(&page);
            Ok(())
        }
        ArtifactCmd::Put {
            artifact_type,
            channel,
            title,
            content,
            tag,
            root,
            create,
            id,
            expect,
            sign_only,
        } => {
            let args = PutArgs {
                artifact_type,
                channel,
                title,
                content: read_arg_or_stdin(&content)?,
                tags: tag,
                root,
                create,
                id,
                expect,
            };
            cmd_put(client, args, sign_only).await
        }
        ArtifactCmd::Publish { event } => {
            cmd_publish(client, &read_arg_or_stdin_path(&event)?).await
        }
    }
}

fn print_json(value: &Value) {
    println!("{value}");
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

fn not_found() -> CliError {
    CliError::NotFound("artifact not found".into())
}

fn parse_uuid(flag: &str, value: &str) -> Result<Uuid, CliError> {
    buzz_core::artifact::canonical_uuid(value)
        .map_err(|e| CliError::Usage(format!("{flag} must be a lowercase, hyphenated UUID: {e}")))
}

fn parse_event_id(flag: &str, value: &str) -> Result<(), CliError> {
    buzz_core::artifact::event_id(value)
        .map(|_| ())
        .map_err(|e| CliError::Usage(format!("{flag}: {e}")))
}

fn parse_events(raw: &str) -> Result<Vec<Value>, CliError> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|e| CliError::Other(format!("relay returned invalid JSON: {e}")))?;
    match value {
        Value::Array(events) => Ok(events),
        _ => Err(CliError::Other("relay response is not an array".into())),
    }
}

/// The current head of `id`, or `None` when it is absent, deleted, or
/// unreadable (the relay does not say which).
async fn fetch_head(client: &BuzzClient, id: &str) -> Result<Option<Value>, CliError> {
    let filter = json!({"artifact": "current", "kinds": [KIND], "#d": [id], "limit": 1});
    let events = parse_events(&client.query(&filter).await?)?;
    Ok(events
        .into_iter()
        .next()
        .filter(|e| event_tag(e, "d") == Some(id)))
}

/// An exact revision by event id, or `None` when absent or unreadable.
async fn fetch_revision(client: &BuzzClient, revision: &str) -> Result<Option<Value>, CliError> {
    let filter = json!({"ids": [revision], "kinds": [KIND], "limit": 1});
    let events = parse_events(&client.query(&filter).await?)?;
    Ok(events
        .into_iter()
        .find(|e| e.get("id").and_then(Value::as_str) == Some(revision)))
}

async fn cmd_get(client: &BuzzClient, id: &str, revision: Option<&str>) -> Result<Value, CliError> {
    parse_uuid("--id", id)?;
    let event = match revision {
        Some(rev) => {
            parse_event_id("--revision", rev)?;
            fetch_revision(client, rev)
                .await?
                .filter(|e| event_tag(e, "d") == Some(id))
        }
        None => fetch_head(client, id).await?,
    };
    event.as_ref().map(item_from_event).ok_or_else(not_found)
}

fn event_tag<'a>(event: &'a Value, name: &str) -> Option<&'a str> {
    event
        .get("tags")?
        .as_array()?
        .iter()
        .filter_map(Value::as_array)
        .find(|t| t.first().and_then(Value::as_str) == Some(name))
        .and_then(|t| t.get(1))
        .and_then(Value::as_str)
}

/// Normalize a raw kind-45010 event into the documented `get` object.
///
/// `author` is the event `pubkey`. NIP-OA `auth` tags are never surfaced, so
/// no caller can mistake an owner attestation for a signature.
pub(crate) fn item_from_event(event: &Value) -> Value {
    let mut tags: Map<String, Value> = Map::new();
    if let Some(all) = event.get("tags").and_then(Value::as_array) {
        for tag in all.iter().filter_map(Value::as_array) {
            let Some(name) = tag.first().and_then(Value::as_str) else {
                continue;
            };
            if RESERVED_TAGS.contains(&name) {
                continue;
            }
            let value = tag.get(1).and_then(Value::as_str).unwrap_or("");
            if let Value::Array(values) = tags
                .entry(name.to_string())
                .or_insert_with(|| Value::Array(Vec::new()))
            {
                values.push(Value::String(value.to_string()));
            }
        }
    }
    let raw = event.get("content").and_then(Value::as_str).unwrap_or("");
    let opt = |name: &str| event_tag(event, name).map_or(Value::Null, |v| json!(v));
    let mut item = json!({
        "id": opt("d"),
        "type": opt("type"),
        "channel": opt("h"),
        "root": opt("root"),
        "title": opt("title"),
        "revision": event.get("id").cloned().unwrap_or(Value::Null),
        "prev": opt("prev"),
        "op": opt("op"),
        "author": event.get("pubkey").cloned().unwrap_or(Value::Null),
        "created_at": event.get("created_at").cloned().unwrap_or(Value::Null),
        "tags": Value::Object(tags),
    });
    match serde_json::from_str::<Value>(raw) {
        Ok(parsed) => item["content"] = parsed,
        Err(_) => {
            item["content"] = json!(raw);
            item["content_raw"] = json!(true);
        }
    }
    item
}

#[derive(Debug, PartialEq)]
pub(crate) struct QuerySpec {
    filter: Value,
    offset: u64,
    limit: u64,
}

impl QuerySpec {
    pub(crate) fn from_args(
        artifact_type: Option<String>,
        channels: Vec<String>,
        tags: Vec<String>,
        limit: Option<u64>,
        cursor: Option<&str>,
        history: bool,
        id: Option<String>,
    ) -> Result<Self, CliError> {
        let limit = limit.unwrap_or(100);
        if limit == 0 || limit > buzz_core::artifact::MAX_PAGE_SIZE as u64 {
            return Err(CliError::Usage(format!(
                "--limit must be between 1 and {}",
                buzz_core::artifact::MAX_PAGE_SIZE
            )));
        }
        let offset = match cursor {
            None => 0,
            Some(c) => c
                .parse::<u64>()
                .ok()
                .filter(|o| *o <= buzz_core::artifact::MAX_OFFSET)
                .ok_or_else(|| CliError::Usage("--cursor is not a cursor from `next`".into()))?,
        };
        let mut filter = Map::new();
        filter.insert("kinds".into(), json!([KIND]));
        filter.insert("limit".into(), json!(limit));
        filter.insert("offset".into(), json!(offset));
        if history {
            let id = id.ok_or_else(|| CliError::Usage("--history requires --id".into()))?;
            if artifact_type.is_some() || !channels.is_empty() || !tags.is_empty() {
                return Err(CliError::Usage(
                    "--history takes only --id, --limit and --cursor".into(),
                ));
            }
            parse_uuid("--id", &id)?;
            filter.insert("artifact".into(), json!("history"));
            filter.insert("#d".into(), json!([id]));
        } else {
            if id.is_some() {
                return Err(CliError::Usage(
                    "--id is only for --history; use `buzz artifact get --id`".into(),
                ));
            }
            let artifact_type =
                artifact_type.ok_or_else(|| CliError::Usage("--type is required".into()))?;
            filter.insert("artifact".into(), json!("current"));
            filter.insert("#type".into(), json!([artifact_type]));
            if !channels.is_empty() {
                for c in &channels {
                    parse_uuid("--channel", c)?;
                }
                filter.insert("#h".into(), json!(dedup(channels)));
            }
            let mut grouped: Vec<(String, Vec<String>)> = Vec::new();
            for raw in tags {
                let (name, value) = split_tag(&raw)?;
                if matches!(name.as_str(), "type" | "h") {
                    return Err(CliError::Usage(format!(
                        "--tag {name}=… is not allowed; use --{}",
                        if name == "h" { "channel" } else { "type" }
                    )));
                }
                match grouped.iter_mut().find(|(n, _)| *n == name) {
                    Some((_, values)) => values.push(value),
                    None => grouped.push((name, vec![value])),
                }
            }
            for (name, values) in grouped {
                filter.insert(format!("#{name}"), json!(dedup(values)));
            }
        }
        Ok(Self {
            filter: Value::Object(filter),
            offset,
            limit,
        })
    }
}

fn dedup(values: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(values.len());
    for v in values {
        if !out.contains(&v) {
            out.push(v);
        }
    }
    out
}

fn split_tag(raw: &str) -> Result<(String, String), CliError> {
    let (name, value) = raw
        .split_once('=')
        .ok_or_else(|| CliError::Usage(format!("--tag must be name=value, got {raw:?}")))?;
    if name.is_empty() {
        return Err(CliError::Usage(format!("--tag has an empty name: {raw:?}")));
    }
    Ok((name.to_string(), value.to_string()))
}

async fn run_query(client: &BuzzClient, spec: &QuerySpec) -> Result<Value, CliError> {
    let events = parse_events(&client.query(&spec.filter).await?)?;
    let full_page = events.len() as u64 >= spec.limit;
    let items: Vec<Value> = events.iter().map(item_from_event).collect();
    let mut out = json!({"items": items, "next": Value::Null});
    if full_page {
        let next = spec.offset + spec.limit;
        if next <= buzz_core::artifact::MAX_OFFSET {
            out["next"] = json!(next.to_string());
        } else {
            // The relay refuses offsets past its cap; say so rather than
            // present a partial listing as complete.
            out["truncated"] = json!(true);
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

fn read_arg_or_stdin(value: &str) -> Result<String, CliError> {
    if value != "-" {
        return Ok(value.to_string());
    }
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| CliError::Usage(format!("failed to read stdin: {e}")))?;
    Ok(buf)
}

fn read_arg_or_stdin_path(path: &str) -> Result<String, CliError> {
    if path == "-" {
        return read_arg_or_stdin("-");
    }
    std::fs::read_to_string(path).map_err(|e| CliError::Usage(format!("cannot read {path}: {e}")))
}

pub(crate) struct PutArgs {
    pub artifact_type: String,
    pub channel: String,
    pub title: String,
    pub content: String,
    pub tags: Vec<String>,
    pub root: Option<String>,
    pub create: bool,
    pub id: Option<String>,
    pub expect: Option<String>,
}

/// The envelope fields `put` resolved before building the event.
#[derive(Debug, PartialEq)]
pub(crate) struct Resolved {
    pub id: String,
    pub op: &'static str,
    pub prev: Option<String>,
    pub root: Option<String>,
}

/// Build the unsigned revision. Validates everything a reader would reject.
pub(crate) fn build_revision(
    args: &PutArgs,
    resolved: &Resolved,
) -> Result<EventBuilder, CliError> {
    let content: Value = serde_json::from_str(&args.content)
        .map_err(|e| CliError::Usage(format!("--content is not valid JSON: {e}")))?;
    if !content.is_object() {
        return Err(CliError::Usage("--content must be a JSON object".into()));
    }
    if args.title.trim().is_empty() {
        return Err(CliError::Usage("--title must not be blank".into()));
    }
    let mut tags: Vec<Vec<String>> = vec![
        vec!["ar".into(), "1".into()],
        vec!["d".into(), resolved.id.clone()],
        vec!["h".into(), args.channel.clone()],
        vec!["type".into(), args.artifact_type.clone()],
        vec!["title".into(), args.title.clone()],
        vec!["op".into(), resolved.op.into()],
    ];
    if let Some(prev) = &resolved.prev {
        tags.push(vec!["prev".into(), prev.clone()]);
    }
    if let Some(root) = &resolved.root {
        tags.push(vec!["root".into(), root.clone()]);
    }
    for raw in &args.tags {
        let (name, value) = split_tag(raw)?;
        if RESERVED_TAGS.contains(&name.as_str()) {
            return Err(CliError::Usage(format!(
                "--tag {name}=… is an envelope tag; use the matching flag"
            )));
        }
        tags.push(vec![name, value]);
    }
    let tags = tags
        .into_iter()
        .map(|t| Tag::parse(t).map_err(|e| CliError::Usage(format!("invalid tag: {e}"))))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(EventBuilder::new(Kind::Custom(KIND), content.to_string()).tags(tags))
}

/// Sign with the client key (injecting `BUZZ_AUTH_TAG`) and check the
/// envelope locally so a malformed write fails as a user error.
fn sign_checked(client: &BuzzClient, builder: EventBuilder) -> Result<Event, CliError> {
    let event = client.sign_event(builder)?;
    buzz_core::artifact::validate(&event)
        .map_err(|e| CliError::Usage(format!("invalid artifact: {e}")))?;
    Ok(event)
}

async fn resolve_put(client: &BuzzClient, args: &PutArgs) -> Result<Resolved, CliError> {
    parse_uuid("--channel", &args.channel)?;
    if let Some(root) = &args.root {
        parse_event_id("--root", root)?;
    }
    match (args.create, &args.expect) {
        (true, Some(_)) | (false, None) => Err(CliError::Usage(
            "exactly one of --create or --expect <revision> is required".into(),
        )),
        (true, None) => {
            let id = match &args.id {
                Some(id) => {
                    parse_uuid("--id", id)?;
                    id.clone()
                }
                None => Uuid::new_v4().to_string(),
            };
            Ok(Resolved {
                id,
                op: "create",
                prev: None,
                root: args.root.clone(),
            })
        }
        (false, Some(expect)) => {
            parse_event_id("--expect", expect)?;
            if let Some(id) = &args.id {
                parse_uuid("--id", id)?;
            }
            // The expected revision supplies `d` and, unless overridden, the
            // conversation anchor: a snapshot without `root` would detach it.
            let base = fetch_revision(client, expect)
                .await?
                .ok_or_else(|| CliError::NotFound("--expect revision not found".into()))?;
            resolve_update(args, &base)
        }
    }
}

/// Derive an update's envelope from the revision named by `--expect`.
pub(crate) fn resolve_update(args: &PutArgs, base: &Value) -> Result<Resolved, CliError> {
    let expect = args.expect.clone().unwrap_or_default();
    let base_id = event_tag(base, "d")
        .ok_or_else(|| CliError::Usage("--expect does not name an artifact revision".into()))?;
    if let Some(id) = &args.id {
        if id != base_id {
            return Err(CliError::Usage(format!(
                "--expect names a revision of {base_id}, not --id {id}"
            )));
        }
    }
    if event_tag(base, "type") != Some(args.artifact_type.as_str()) {
        return Err(CliError::Usage(
            "--type differs from the artifact's type, which is immutable".into(),
        ));
    }
    if event_tag(base, "h") != Some(args.channel.as_str()) {
        return Err(CliError::Usage(
            "--channel must be the artifact's current home (moves are not supported)".into(),
        ));
    }
    if event_tag(base, "op") == Some("delete") {
        return Err(CliError::Usage(
            "the artifact is deleted; restore is not supported".into(),
        ));
    }
    Ok(Resolved {
        id: base_id.to_string(),
        op: "update",
        prev: Some(expect),
        root: args
            .root
            .clone()
            .or_else(|| event_tag(base, "root").map(str::to_string)),
    })
}

fn conflict(message: &str, expected: Option<&str>, current: Option<Value>) -> CliError {
    let message = message
        .strip_prefix("conflict: ")
        .unwrap_or(message)
        .to_string();
    let mut detail = Map::new();
    detail.insert(
        "expected".into(),
        expected.map_or(Value::Null, |e| json!(e)),
    );
    detail.insert(
        "current".into(),
        current.as_ref().map_or(Value::Null, item_from_event),
    );
    CliError::ConflictDetail { message, detail }
}

/// Read the head for a conflict report; a failed read reports `null`.
async fn current_for_conflict(client: &BuzzClient, id: &str) -> Option<Value> {
    fetch_head(client, id).await.ok().flatten()
}

fn write_result(event: &Event, resolved: &Resolved) -> Value {
    json!({
        "id": resolved.id,
        "revision": event.id.to_hex(),
        "prev": resolved.prev,
        "op": resolved.op,
    })
}

async fn cmd_put(client: &BuzzClient, args: PutArgs, sign_only: bool) -> Result<(), CliError> {
    let resolved = resolve_put(client, &args).await?;
    let event = sign_checked(client, build_revision(&args, &resolved)?)?;
    if sign_only {
        print_json(&json!({
            "event": serde_json::to_value(&event)
                .map_err(|e| CliError::Other(format!("event serialization failed: {e}")))?,
            "id": resolved.id,
            "revision": event.id.to_hex(),
        }));
        return Ok(());
    }
    match client.submit_event(event.clone()).await {
        Ok(raw) => {
            check_accepted(&raw)?;
        }
        Err(CliError::Relay { status: 409, body }) => {
            let current = current_for_conflict(client, &resolved.id).await;
            return Err(conflict(&body, resolved.prev.as_deref(), current));
        }
        Err(CliError::DeliveryUnknown(msg)) => {
            // Resubmitting an accepted revision is a no-op, but `put` signs a
            // fresh one each run; settle the outcome from the head instead.
            match fetch_head(client, &resolved.id).await {
                Ok(Some(head))
                    if head.get("id").and_then(Value::as_str) == Some(&event.id.to_hex()) => {}
                _ => return Err(CliError::DeliveryUnknown(msg)),
            }
        }
        Err(e) => return Err(e),
    }
    print_json(&write_result(&event, &resolved));
    Ok(())
}

/// A 2xx write response must say `accepted`; a duplicate is success.
fn check_accepted(raw: &str) -> Result<(), CliError> {
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|e| CliError::Other(format!("relay response is not JSON: {e} ({raw})")))?;
    if parsed.get("accepted").and_then(Value::as_bool) == Some(true) {
        return Ok(());
    }
    let message = parsed.get("message").and_then(Value::as_str).unwrap_or("");
    Err(CliError::Other(format!("relay rejected event: {message}")))
}

/// Parse and check a stored signed revision before publishing it as is.
pub(crate) fn parse_stored_event(raw: &str, me: &nostr::PublicKey) -> Result<Event, CliError> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|e| CliError::Usage(format!("--event is not JSON: {e}")))?;
    // Accept the `--sign-only` envelope as well as a bare event.
    let value = match value.get("event") {
        Some(inner) if value.get("revision").is_some() => inner.clone(),
        _ => value,
    };
    let event: Event = serde_json::from_value(value)
        .map_err(|e| CliError::Usage(format!("--event is not a nostr event: {e}")))?;
    event
        .verify()
        .map_err(|e| CliError::Usage(format!("--event signature does not verify: {e}")))?;
    buzz_core::artifact::validate(&event)
        .map_err(|e| CliError::Usage(format!("--event is not a valid artifact revision: {e}")))?;
    if event.pubkey != *me {
        return Err(CliError::Usage(format!(
            "--event is signed by {}, not this CLI's key {}",
            event.pubkey.to_hex(),
            me.to_hex()
        )));
    }
    Ok(event)
}

/// How a head read after `publish` relates to the published event.
#[derive(Debug, PartialEq)]
pub(crate) enum HeadCheck {
    /// The head is this event.
    Ours,
    /// The read has not caught up: no head yet on create, or still the
    /// revision this event replaced. Not an established conflict.
    Stale,
    /// Another revision is current.
    Other,
}

pub(crate) fn classify_head(event: &Event, head: Option<&Value>) -> HeadCheck {
    let ours = event.id.to_hex();
    let prev = event
        .tags
        .iter()
        .find(|t| t.as_slice().first().map(String::as_str) == Some("prev"))
        .and_then(|t| t.as_slice().get(1).cloned());
    match head.and_then(|h| h.get("id")).and_then(Value::as_str) {
        Some(id) if id == ours => HeadCheck::Ours,
        Some(id) if Some(id) == prev.as_deref() => HeadCheck::Stale,
        Some(_) => HeadCheck::Other,
        None => HeadCheck::Stale,
    }
}

async fn cmd_publish(client: &BuzzClient, raw: &str) -> Result<(), CliError> {
    let out = publish(client, raw).await?;
    print_json(&out);
    Ok(())
}

/// Any failure to read the head back after a submit leaves the outcome
/// open, whatever its cause (network, auth, malformed body). Report it as
/// retryable exit 2 so the caller keeps the stored event and retries.
fn readback_failed(e: &CliError) -> CliError {
    CliError::Relay {
        status: 503,
        body: format!("submitted, but the head read failed ({e}); keep the event and retry"),
    }
}

/// Publish a stored revision as is and confirm it is the head.
///
/// A head that is still this event's `prev` (or absent, on create) is a
/// read that has not caught up, not a conflict. That includes a submit the
/// relay acknowledged as a duplicate: the revision was accepted, so a head
/// equal to `prev` can only be a lagging read. It is retried and, if it
/// never catches up, reported as retryable exit 2. Only a different head
/// is a conflict (exit 5).
async fn publish(client: &BuzzClient, raw: &str) -> Result<Value, CliError> {
    let event = parse_stored_event(raw, &client.keys().public_key())?;
    let env = buzz_core::artifact::validate(&event)
        .map_err(|e| CliError::Usage(format!("invalid artifact: {e}")))?;
    let id = env.id.to_string();
    let prev = env.prev.as_ref().map(hex::encode);
    match client.submit_event(event.clone()).await {
        Ok(raw) => check_accepted(&raw)?,
        Err(CliError::Relay { status: 409, body }) => {
            let current = current_for_conflict(client, &id).await;
            return Err(conflict(&body, prev.as_deref(), current));
        }
        // Outcome unknown: the head read below settles it either way.
        Err(CliError::DeliveryUnknown(_)) => {}
        Err(e) => return Err(e),
    }
    for attempt in 0..HEAD_READ_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(HEAD_READ_DELAY).await;
        }
        let head = fetch_head(client, &id)
            .await
            .map_err(|e| readback_failed(&e))?;
        match classify_head(&event, head.as_ref()) {
            HeadCheck::Ours => return Ok(json!({"id": id, "revision": event.id.to_hex()})),
            HeadCheck::Other => {
                return Err(conflict(
                    "artifact head is another revision",
                    prev.as_deref(),
                    head,
                ))
            }
            HeadCheck::Stale => {}
        }
    }
    Err(CliError::Relay {
        status: 503,
        body: "published, but the head read has not caught up; keep the event and retry".into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nostr::Keys;

    const CHANNEL: &str = "9b353519-f4fe-4757-aef4-bec6cc0ae54c";
    const ID: &str = "04737c81-e5e8-4412-bb47-f446813cfeba";

    fn args() -> PutArgs {
        PutArgs {
            artifact_type: "kettle.work".into(),
            channel: CHANNEL.into(),
            title: "Post 3 of 6".into(),
            content: r#"{"v":1,"notes":"n"}"#.into(),
            tags: vec!["status=review".into(), "brand=b".into(), "set=s1".into()],
            root: None,
            create: true,
            id: Some(ID.into()),
            expect: None,
        }
    }

    fn sign(builder: EventBuilder, keys: &Keys) -> Event {
        builder.sign_with_keys(keys).unwrap()
    }

    fn tag<'a>(event: &'a Event, name: &str) -> Vec<&'a str> {
        event
            .tags
            .iter()
            .filter(|t| t.as_slice()[0] == name)
            .map(|t| t.as_slice()[1].as_str())
            .collect()
    }

    fn create() -> Resolved {
        Resolved {
            id: ID.into(),
            op: "create",
            prev: None,
            root: None,
        }
    }

    #[test]
    fn create_builds_a_valid_envelope_with_client_tags() {
        let keys = Keys::generate();
        let event = sign(build_revision(&args(), &create()).unwrap(), &keys);
        buzz_core::artifact::validate(&event).expect("valid NIP-AR envelope");
        assert_eq!(tag(&event, "ar"), ["1"]);
        assert_eq!(tag(&event, "d"), [ID]);
        assert_eq!(tag(&event, "h"), [CHANNEL]);
        assert_eq!(tag(&event, "op"), ["create"]);
        assert!(tag(&event, "prev").is_empty());
        assert_eq!(tag(&event, "status"), ["review"]);
        assert_eq!(event.kind.as_u16(), KIND);
    }

    #[test]
    fn content_must_be_a_json_object() {
        for bad in ["[1]", "\"s\"", "nope", "1"] {
            let mut a = args();
            a.content = bad.into();
            assert!(
                matches!(build_revision(&a, &create()), Err(CliError::Usage(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn envelope_tags_cannot_be_smuggled_through_tag() {
        for name in RESERVED_TAGS {
            let mut a = args();
            a.tags = vec![format!("{name}=x")];
            assert!(
                matches!(build_revision(&a, &create()), Err(CliError::Usage(_))),
                "{name}"
            );
        }
    }

    fn base_revision(keys: &Keys, root: Option<&str>, op: &str) -> Value {
        let mut a = args();
        a.title = "old".into();
        let resolved = Resolved {
            id: ID.into(),
            op: if op == "create" { "create" } else { "update" },
            prev: (op != "create").then(|| "a".repeat(64)),
            root: root.map(str::to_string),
        };
        serde_json::to_value(sign(build_revision(&a, &resolved).unwrap(), keys)).unwrap()
    }

    fn update_args(expect: &str) -> PutArgs {
        let mut a = args();
        a.create = false;
        a.id = None;
        a.expect = Some(expect.into());
        a
    }

    #[test]
    fn update_carries_d_and_root_from_the_expected_revision() {
        let keys = Keys::generate();
        let root = "c".repeat(64);
        let base = base_revision(&keys, Some(&root), "create");
        let expect = base["id"].as_str().unwrap().to_string();
        let r = resolve_update(&update_args(&expect), &base).unwrap();
        assert_eq!(
            r,
            Resolved {
                id: ID.into(),
                op: "update",
                prev: Some(expect.clone()),
                root: Some(root),
            }
        );
        let event = sign(build_revision(&update_args(&expect), &r).unwrap(), &keys);
        buzz_core::artifact::validate(&event).expect("valid update");
        assert_eq!(tag(&event, "prev"), [expect.as_str()]);
    }

    #[test]
    fn explicit_root_overrides_the_carried_one() {
        let keys = Keys::generate();
        let base = base_revision(&keys, Some(&"c".repeat(64)), "create");
        let mut a = update_args(base["id"].as_str().unwrap());
        a.root = Some("d".repeat(64));
        assert_eq!(
            resolve_update(&a, &base).unwrap().root,
            Some("d".repeat(64))
        );
    }

    #[test]
    fn update_rejects_wrong_id_type_home_or_deleted_base() {
        let keys = Keys::generate();
        let base = base_revision(&keys, None, "create");
        let expect = base["id"].as_str().unwrap().to_string();

        let mut a = update_args(&expect);
        a.id = Some("17cfe3ca-b3d0-4a76-a2a4-4eaf0d3a4109".into());
        assert!(matches!(resolve_update(&a, &base), Err(CliError::Usage(_))));

        let mut a = update_args(&expect);
        a.artifact_type = "kettle.asset".into();
        assert!(matches!(resolve_update(&a, &base), Err(CliError::Usage(_))));

        let mut a = update_args(&expect);
        a.channel = "17cfe3ca-b3d0-4a76-a2a4-4eaf0d3a4109".into();
        assert!(matches!(resolve_update(&a, &base), Err(CliError::Usage(_))));

        let mut deleted = base.clone();
        for t in deleted["tags"].as_array_mut().unwrap() {
            if t[0] == "op" {
                t[1] = json!("delete");
            }
        }
        assert!(matches!(
            resolve_update(&update_args(&expect), &deleted),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn item_groups_client_tags_and_hides_envelope_and_auth() {
        let keys = Keys::generate();
        let mut a = args();
        a.tags = vec![
            "status=review".into(),
            "parent=p1".into(),
            "parent=p2".into(),
        ];
        let mut event =
            serde_json::to_value(sign(build_revision(&a, &create()).unwrap(), &keys)).unwrap();
        event["tags"].as_array_mut().unwrap().push(json!([
            "auth",
            "a".repeat(64),
            "",
            "b".repeat(128)
        ]));
        let item = item_from_event(&event);
        assert_eq!(item["id"], ID);
        assert_eq!(item["type"], "kettle.work");
        assert_eq!(item["channel"], CHANNEL);
        assert_eq!(item["root"], Value::Null);
        assert_eq!(item["prev"], Value::Null);
        assert_eq!(item["op"], "create");
        assert_eq!(item["author"], keys.public_key().to_hex());
        assert_eq!(item["revision"], event["id"]);
        assert_eq!(
            item["tags"],
            json!({"status": ["review"], "parent": ["p1", "p2"]})
        );
        assert_eq!(item["content"], json!({"v": 1, "notes": "n"}));
        assert!(item.get("content_raw").is_none());
        assert!(item.get("agent_owner").is_none());
    }

    #[test]
    fn item_reports_unparseable_content_raw() {
        let mut event =
            json!({"id": "e", "pubkey": "p", "created_at": 1, "tags": [["d", ID]], "content": ""});
        let item = item_from_event(&event);
        assert_eq!(item["content"], "");
        assert_eq!(item["content_raw"], true);
        event["content"] = json!("{oops");
        assert_eq!(item_from_event(&event)["content_raw"], true);
    }

    #[test]
    fn query_ands_names_and_ors_repeated_values() {
        let spec = QuerySpec::from_args(
            Some("kettle.work".into()),
            vec![CHANNEL.into()],
            vec![
                "status=delivered".into(),
                "status=review".into(),
                "brand=b".into(),
            ],
            Some(50),
            Some("100"),
            false,
            None,
        )
        .unwrap();
        assert_eq!(
            spec.filter,
            json!({
                "artifact": "current", "kinds": [KIND], "limit": 50, "offset": 100,
                "#type": ["kettle.work"], "#h": [CHANNEL],
                "#status": ["delivered", "review"], "#brand": ["b"],
            })
        );
        buzz_core::artifact::parse_query(&spec.filter).expect("relay accepts the filter");
    }

    #[test]
    fn history_filter_is_accepted_by_the_relay_parser() {
        let spec =
            QuerySpec::from_args(None, vec![], vec![], None, None, true, Some(ID.into())).unwrap();
        assert_eq!(spec.filter["artifact"], "history");
        assert_eq!(spec.filter["#d"], json!([ID]));
        buzz_core::artifact::parse_query(&spec.filter).expect("relay accepts the filter");
    }

    #[test]
    fn query_rejects_bad_combinations() {
        let q = |t: Option<&str>,
                 tags: Vec<&str>,
                 limit,
                 cursor: Option<&str>,
                 history,
                 id: Option<&str>| {
            QuerySpec::from_args(
                t.map(str::to_string),
                vec![],
                tags.into_iter().map(str::to_string).collect(),
                limit,
                cursor,
                history,
                id.map(str::to_string),
            )
        };
        assert!(q(None, vec![], None, None, false, None).is_err());
        assert!(q(Some("t"), vec![], Some(0), None, false, None).is_err());
        assert!(q(Some("t"), vec![], Some(1001), None, false, None).is_err());
        assert!(q(Some("t"), vec![], None, Some("x"), false, None).is_err());
        assert!(q(Some("t"), vec![], None, Some("10001"), false, None).is_err());
        assert!(q(Some("t"), vec!["h=x"], None, None, false, None).is_err());
        assert!(q(Some("t"), vec!["novalue"], None, None, false, None).is_err());
        assert!(q(Some("t"), vec![], None, None, false, Some(ID)).is_err());
        assert!(q(None, vec![], None, None, true, None).is_err());
        assert!(q(Some("t"), vec![], None, None, true, Some(ID)).is_err());
        assert!(q(Some("t"), vec![], Some(1000), None, false, None).is_ok());
    }

    #[test]
    fn stored_event_must_verify_and_belong_to_the_caller() {
        let keys = Keys::generate();
        let event = sign(build_revision(&args(), &create()).unwrap(), &keys);
        let raw = serde_json::to_string(&event).unwrap();
        assert_eq!(
            parse_stored_event(&raw, &keys.public_key()).unwrap().id,
            event.id
        );

        // The --sign-only output envelope is accepted too.
        let wrapped = json!({"event": event, "id": ID, "revision": event.id.to_hex()}).to_string();
        assert_eq!(
            parse_stored_event(&wrapped, &keys.public_key()).unwrap().id,
            event.id
        );

        let other = Keys::generate();
        assert!(matches!(
            parse_stored_event(&raw, &other.public_key()),
            Err(CliError::Usage(_))
        ));

        let mut tampered: Value = serde_json::from_str(&raw).unwrap();
        tampered["content"] = json!("{\"v\":2}");
        assert!(parse_stored_event(&tampered.to_string(), &keys.public_key()).is_err());

        let not_artifact = sign(EventBuilder::new(Kind::Custom(9), "hi"), &keys);
        assert!(parse_stored_event(
            &serde_json::to_string(&not_artifact).unwrap(),
            &keys.public_key()
        )
        .is_err());
    }

    #[test]
    fn head_check_separates_stale_reads_from_conflicts() {
        let keys = Keys::generate();
        let prev = "a".repeat(64);
        let mut a = args();
        a.create = false;
        let resolved = Resolved {
            id: ID.into(),
            op: "update",
            prev: Some(prev.clone()),
            root: None,
        };
        let event = sign(build_revision(&a, &resolved).unwrap(), &keys);
        let head = |id: &str| json!({"id": id});
        assert_eq!(
            classify_head(&event, Some(&head(&event.id.to_hex()))),
            HeadCheck::Ours
        );
        assert_eq!(classify_head(&event, Some(&head(&prev))), HeadCheck::Stale);
        assert_eq!(classify_head(&event, None), HeadCheck::Stale);
        assert_eq!(
            classify_head(&event, Some(&head(&"f".repeat(64)))),
            HeadCheck::Other
        );
    }

    #[test]
    fn conflict_error_carries_expected_and_current() {
        let current = json!({"id": "e", "pubkey": "p", "created_at": 1, "tags": [["d", ID]], "content": "{}"});
        let err = conflict(
            "conflict: artifact head changed",
            Some("abc"),
            Some(current),
        );
        assert_eq!(crate::error::exit_code(&err), 5);
        assert_eq!(err.to_string(), "conflict: artifact head changed");
        let CliError::ConflictDetail { detail, .. } = err else {
            panic!("expected ConflictDetail");
        };
        assert_eq!(detail["expected"], "abc");
        assert_eq!(detail["current"]["id"], ID);

        let err = conflict("artifact identity is taken", None, None);
        let CliError::ConflictDetail { detail, .. } = err else {
            panic!("expected ConflictDetail");
        };
        assert_eq!(detail["expected"], Value::Null);
        assert_eq!(detail["current"], Value::Null);
    }

    /// A relay whose `/events` accepts the submit and whose `/query`
    /// answers with `query_status` and `query_body`.
    async fn readback_relay(
        query_status: u16,
        query_body: &'static str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{http::StatusCode, routing::post, Router};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app =
            Router::new()
                .route(
                    "/events",
                    post(|| async {
                        axum::Json(json!({"event_id": "x", "accepted": true, "message": ""}))
                    }),
                )
                .route(
                    "/query",
                    post(move || async move {
                        (StatusCode::from_u16(query_status).unwrap(), query_body)
                    }),
                );
        let server = tokio::spawn(async { axum::serve(listener, app).await.unwrap() });
        (url, server)
    }

    #[tokio::test]
    async fn publish_readback_failure_after_submit_is_retryable_exit_2() {
        for (status, body) in [
            (200, "not json"),
            (200, "{}"),
            (403, "{\"error\":\"forbidden\"}"),
            (401, ""),
        ] {
            let keys = Keys::generate();
            let event = sign(build_revision(&args(), &create()).unwrap(), &keys);
            let (url, server) = readback_relay(status, body).await;
            let client = BuzzClient::new(url, keys, None, None).unwrap();
            let err = publish(&client, &serde_json::to_string(&event).unwrap())
                .await
                .unwrap_err();
            assert_eq!(crate::error::exit_code(&err), 2, "{status} {body}: {err}");
            assert!(
                crate::error::is_retryable_error(&err),
                "{status} {body}: {err}"
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn publish_confirms_its_own_head() {
        let keys = Keys::generate();
        let event = sign(build_revision(&args(), &create()).unwrap(), &keys);
        let head: &'static str = Box::leak(
            serde_json::to_string(&json!([event]))
                .unwrap()
                .into_boxed_str(),
        );
        let (url, server) = readback_relay(200, head).await;
        let client = BuzzClient::new(url, keys, None, None).unwrap();
        let out = publish(&client, &serde_json::to_string(&event).unwrap())
            .await
            .unwrap();
        assert_eq!(out, json!({"id": ID, "revision": event.id.to_hex()}));
        server.abort();
    }
}
