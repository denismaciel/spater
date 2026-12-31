//! Port of asynq's `internal/base`: Redis key layout, task states, and
//! message encoding. Everything here must stay byte-for-byte compatible
//! with Go asynq.

use std::fmt::Write as _;

use chrono::{DateTime, Datelike, Utc};
use md5::{Digest, Md5};
use prost::encoding;
use prost::Message;

pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/asynq.rs"));
}

pub use pb::TaskMessage;

/// Version of Go asynq whose wire format we mirror.
pub const ASYNQ_VERSION: &str = "0.26.0";

pub const DEFAULT_QUEUE_NAME: &str = "default";

pub const ALL_SERVERS: &str = "asynq:servers";
pub const ALL_WORKERS: &str = "asynq:workers";
pub const ALL_SCHEDULERS: &str = "asynq:schedulers";
pub const ALL_QUEUES: &str = "asynq:queues";
pub const CANCEL_CHANNEL: &str = "asynq:cancel";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    Active = 1,
    Pending,
    Scheduled,
    Retry,
    Archived,
    Completed,
    Aggregating,
    Queued,
}

impl TaskState {
    pub fn as_str(self) -> &'static str {
        match self {
            TaskState::Active => "active",
            TaskState::Pending => "pending",
            TaskState::Scheduled => "scheduled",
            TaskState::Retry => "retry",
            TaskState::Archived => "archived",
            TaskState::Completed => "completed",
            TaskState::Aggregating => "aggregating",
            TaskState::Queued => "queued",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "active" => TaskState::Active,
            "pending" => TaskState::Pending,
            "scheduled" => TaskState::Scheduled,
            "retry" => TaskState::Retry,
            "archived" => TaskState::Archived,
            "completed" => TaskState::Completed,
            "aggregating" => TaskState::Aggregating,
            "queued" => TaskState::Queued,
            _ => return None,
        })
    }
}

pub fn validate_queue_name(qname: &str) -> Result<(), &'static str> {
    if qname.trim().is_empty() {
        return Err("queue name must contain one or more characters");
    }
    Ok(())
}

/// Stack-allocated `YYYY-MM-DD` UTC date string (zero heap allocations).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtcDate([u8; 10]);

impl UtcDate {
    pub fn from_datetime(dt: DateTime<Utc>) -> Self {
        let y = dt.year().clamp(0, 9999) as u32;
        let m = dt.month();
        let d = dt.day();
        Self([
            b'0' + ((y / 1000) % 10) as u8,
            b'0' + ((y / 100) % 10) as u8,
            b'0' + ((y / 10) % 10) as u8,
            b'0' + (y % 10) as u8,
            b'-',
            b'0' + (m / 10) as u8,
            b'0' + (m % 10) as u8,
            b'-',
            b'0' + (d / 10) as u8,
            b'0' + (d % 10) as u8,
        ])
    }

    pub fn as_str(&self) -> &str {
        // Safe: all 10 bytes are ASCII digits or '-'.
        std::str::from_utf8(&self.0).expect("ASCII date")
    }
}

/// Converts a UTC `DateTime` into a protobuf `Timestamp`.
pub fn proto_timestamp(dt: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
    }
}

fn queue_key_parts(qname: &str, parts: &[&str]) -> String {
    let extra: usize = parts.iter().map(|p| p.len()).sum();
    // "asynq:{" (7) + qname + "}:" (2) + extra
    let mut out = String::with_capacity(9 + qname.len() + extra);
    out.push_str("asynq:{");
    out.push_str(qname);
    out.push_str("}:");
    for part in parts {
        out.push_str(part);
    }
    out
}

// The `{qname}` braces are a Redis Cluster hash tag: every key of a queue
// hashes to the same slot, which lets Lua scripts touch several of them.
pub fn queue_key_prefix(qname: &str) -> String {
    queue_key_parts(qname, &[])
}

pub fn task_key_prefix(qname: &str) -> String {
    queue_key_parts(qname, &["t:"])
}

pub fn task_key(qname: &str, id: &str) -> String {
    queue_key_parts(qname, &["t:", id])
}

pub fn pending_key(qname: &str) -> String {
    queue_key_parts(qname, &["pending"])
}

pub fn active_key(qname: &str) -> String {
    queue_key_parts(qname, &["active"])
}

pub fn scheduled_key(qname: &str) -> String {
    queue_key_parts(qname, &["scheduled"])
}

pub fn retry_key(qname: &str) -> String {
    queue_key_parts(qname, &["retry"])
}

pub fn archived_key(qname: &str) -> String {
    queue_key_parts(qname, &["archived"])
}

pub fn lease_key(qname: &str) -> String {
    queue_key_parts(qname, &["lease"])
}

pub fn completed_key(qname: &str) -> String {
    queue_key_parts(qname, &["completed"])
}

pub fn paused_key(qname: &str) -> String {
    queue_key_parts(qname, &["paused"])
}

pub fn processed_total_key(qname: &str) -> String {
    queue_key_parts(qname, &["processed"])
}

pub fn failed_total_key(qname: &str) -> String {
    queue_key_parts(qname, &["failed"])
}

/// `date` must be a UTC date formatted as `YYYY-MM-DD`.
pub fn processed_key(qname: &str, date: &str) -> String {
    queue_key_parts(qname, &["processed:", date])
}

/// `date` must be a UTC date formatted as `YYYY-MM-DD`.
pub fn failed_key(qname: &str, date: &str) -> String {
    queue_key_parts(qname, &["failed:", date])
}

pub fn server_info_key(hostname: &str, pid: u32, server_id: &str) -> String {
    let mut out = String::with_capacity(28 + hostname.len() + server_id.len());
    let _ = write!(out, "asynq:servers:{{{hostname}:{pid}:{server_id}}}");
    out
}

pub fn workers_key(hostname: &str, pid: u32, server_id: &str) -> String {
    let mut out = String::with_capacity(28 + hostname.len() + server_id.len());
    let _ = write!(out, "asynq:workers:{{{hostname}:{pid}:{server_id}}}");
    out
}

pub fn scheduler_entries_key(scheduler_id: &str) -> String {
    let mut out = String::with_capacity(19 + scheduler_id.len());
    out.push_str("asynq:schedulers:{");
    out.push_str(scheduler_id);
    out.push('}');
    out
}

pub fn scheduler_history_key(entry_id: &str) -> String {
    let mut out = String::with_capacity(24 + entry_id.len());
    out.push_str("asynq:scheduler_history:");
    out.push_str(entry_id);
    out
}

/// Go distinguishes a nil payload (no checksum suffix) from an empty one;
/// `None` here corresponds to nil.
pub fn unique_key(qname: &str, task_type: &str, payload: Option<&[u8]>) -> String {
    let hex_len = if payload.is_some() { 32 } else { 0 };
    // "asynq:{" (7) + qname + "}:unique:" (9) + task_type + ":" (1) + hex_len
    let mut out = String::with_capacity(17 + qname.len() + task_type.len() + hex_len);
    out.push_str("asynq:{");
    out.push_str(qname);
    out.push_str("}:unique:");
    out.push_str(task_type);
    out.push(':');
    if let Some(p) = payload {
        let digest = Md5::digest(p);
        let mut hex_buf = [0u8; 32];
        hex::encode_to_slice(digest, &mut hex_buf).expect("16-byte MD5 fits in 32 hex bytes");
        out.push_str(std::str::from_utf8(&hex_buf).expect("ASCII hex"));
    }
    out
}

pub fn group_key_prefix(qname: &str) -> String {
    queue_key_parts(qname, &["g:"])
}

pub fn group_key(qname: &str, gkey: &str) -> String {
    queue_key_parts(qname, &["g:", gkey])
}

pub fn aggregation_set_key(qname: &str, gname: &str, set_id: &str) -> String {
    queue_key_parts(qname, &["g:", gname, ":", set_id])
}

pub fn all_groups(qname: &str) -> String {
    queue_key_parts(qname, &["groups"])
}

pub fn all_aggregation_sets(qname: &str) -> String {
    queue_key_parts(qname, &["aggregation_sets"])
}

/// Optional field overrides for [`encode_message_with`], avoiding a full
/// `TaskMessage::clone()` (payload + headers) when recording completion,
/// retries, or archive transitions.
#[derive(Debug, Default, Clone, Copy)]
pub struct MessageOverrides<'a> {
    pub retried: Option<i32>,
    pub error_msg: Option<&'a str>,
    pub last_failed_at: Option<i64>,
    pub completed_at: Option<i64>,
}

/// Encodes `msg` with selected scalar/error overrides without cloning
/// `msg.payload` or `msg.headers`.
pub fn encode_message_with(msg: &TaskMessage, overrides: MessageOverrides<'_>) -> Vec<u8> {
    let retried = overrides.retried.unwrap_or(msg.retried);
    let error_msg = overrides.error_msg.unwrap_or(msg.error_msg.as_str());
    let last_failed_at = overrides.last_failed_at.unwrap_or(msg.last_failed_at);
    let completed_at = overrides.completed_at.unwrap_or(msg.completed_at);

    // Pre-size output buffer to avoid reallocations.
    let mut len = 0usize;
    if !msg.r#type.is_empty() {
        len += encoding::key_len(1)
            + encoding::encoded_len_varint(msg.r#type.len() as u64)
            + msg.r#type.len();
    }
    if !msg.payload.is_empty() {
        len += encoding::key_len(2)
            + encoding::encoded_len_varint(msg.payload.len() as u64)
            + msg.payload.len();
    }
    if !msg.id.is_empty() {
        len +=
            encoding::key_len(3) + encoding::encoded_len_varint(msg.id.len() as u64) + msg.id.len();
    }
    if !msg.queue.is_empty() {
        len += encoding::key_len(4)
            + encoding::encoded_len_varint(msg.queue.len() as u64)
            + msg.queue.len();
    }
    if msg.retry != 0 {
        len += encoding::int32::encoded_len(5, &msg.retry);
    }
    if retried != 0 {
        len += encoding::int32::encoded_len(6, &retried);
    }
    if !error_msg.is_empty() {
        len += encoding::key_len(7)
            + encoding::encoded_len_varint(error_msg.len() as u64)
            + error_msg.len();
    }
    if msg.timeout != 0 {
        len += encoding::int64::encoded_len(8, &msg.timeout);
    }
    if msg.deadline != 0 {
        len += encoding::int64::encoded_len(9, &msg.deadline);
    }
    if !msg.unique_key.is_empty() {
        len += encoding::key_len(10)
            + encoding::encoded_len_varint(msg.unique_key.len() as u64)
            + msg.unique_key.len();
    }
    if last_failed_at != 0 {
        len += encoding::int64::encoded_len(11, &last_failed_at);
    }
    if msg.retention != 0 {
        len += encoding::int64::encoded_len(12, &msg.retention);
    }
    if completed_at != 0 {
        len += encoding::int64::encoded_len(13, &completed_at);
    }
    if !msg.group_key.is_empty() {
        len += encoding::key_len(14)
            + encoding::encoded_len_varint(msg.group_key.len() as u64)
            + msg.group_key.len();
    }
    if !msg.headers.is_empty() {
        len += encoding::hash_map::encoded_len(
            encoding::string::encoded_len,
            encoding::string::encoded_len,
            15,
            &msg.headers,
        );
    }

    let mut buf = Vec::with_capacity(len);
    encode_str_field(1, &msg.r#type, &mut buf);
    if !msg.payload.is_empty() {
        encoding::encode_key(2, encoding::WireType::LengthDelimited, &mut buf);
        encoding::encode_varint(msg.payload.len() as u64, &mut buf);
        buf.extend_from_slice(&msg.payload);
    }
    encode_str_field(3, &msg.id, &mut buf);
    encode_str_field(4, &msg.queue, &mut buf);
    if msg.retry != 0 {
        encoding::int32::encode(5, &msg.retry, &mut buf);
    }
    if retried != 0 {
        encoding::int32::encode(6, &retried, &mut buf);
    }
    encode_str_field(7, error_msg, &mut buf);
    if msg.timeout != 0 {
        encoding::int64::encode(8, &msg.timeout, &mut buf);
    }
    if msg.deadline != 0 {
        encoding::int64::encode(9, &msg.deadline, &mut buf);
    }
    encode_str_field(10, &msg.unique_key, &mut buf);
    if last_failed_at != 0 {
        encoding::int64::encode(11, &last_failed_at, &mut buf);
    }
    if msg.retention != 0 {
        encoding::int64::encode(12, &msg.retention, &mut buf);
    }
    if completed_at != 0 {
        encoding::int64::encode(13, &completed_at, &mut buf);
    }
    encode_str_field(14, &msg.group_key, &mut buf);
    if !msg.headers.is_empty() {
        encoding::hash_map::encode(
            encoding::string::encode,
            encoding::string::encoded_len,
            encoding::string::encode,
            encoding::string::encoded_len,
            15,
            &msg.headers,
            &mut buf,
        );
    }
    debug_assert_eq!(buf.len(), len);
    buf
}

fn encode_str_field(tag: u32, value: &str, buf: &mut Vec<u8>) {
    if !value.is_empty() {
        encoding::encode_key(tag, encoding::WireType::LengthDelimited, buf);
        encoding::encode_varint(value.len() as u64, buf);
        buf.extend_from_slice(value.as_bytes());
    }
}

pub fn encode_message(msg: &TaskMessage) -> Vec<u8> {
    msg.encode_to_vec()
}

pub fn decode_message(data: &[u8]) -> Result<TaskMessage, prost::DecodeError> {
    TaskMessage::decode(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_match_go() {
        assert_eq!(task_key("default", "abc"), "asynq:{default}:t:abc");
        assert_eq!(pending_key("critical"), "asynq:{critical}:pending");
        assert_eq!(
            processed_key("default", "2026-11-04"),
            "asynq:{default}:processed:2026-11-04"
        );
        assert_eq!(
            server_info_key("host", 42, "sid"),
            "asynq:servers:{host:42:sid}"
        );
        assert_eq!(aggregation_set_key("q", "g1", "s1"), "asynq:{q}:g:g1:s1");
    }

    #[test]
    fn unique_key_uses_md5_of_payload() {
        assert_eq!(
            unique_key("default", "email:send", Some(b"hello")),
            "asynq:{default}:unique:email:send:5d41402abc4b2a76b9719d911017c592"
        );
        assert_eq!(
            unique_key("default", "email:send", None),
            "asynq:{default}:unique:email:send:"
        );
    }

    #[test]
    fn task_state_roundtrip() {
        for s in [
            TaskState::Active,
            TaskState::Pending,
            TaskState::Scheduled,
            TaskState::Retry,
            TaskState::Archived,
            TaskState::Completed,
            TaskState::Aggregating,
            TaskState::Queued,
        ] {
            assert_eq!(TaskState::parse(s.as_str()), Some(s));
        }
    }

    #[test]
    fn message_roundtrip() {
        let msg = TaskMessage {
            r#type: "email:send".into(),
            payload: b"{\"to\":\"x\"}".to_vec(),
            id: "id-1".into(),
            queue: "default".into(),
            retry: 25,
            timeout: 1800,
            headers: [("k".to_string(), "v".to_string())].into(),
            ..Default::default()
        };
        assert_eq!(decode_message(&encode_message(&msg)).unwrap(), msg);
    }

    #[test]
    fn utc_date_matches_chrono_format() {
        let dt = DateTime::from_timestamp(1_793_750_400, 0).unwrap();
        assert_eq!(
            UtcDate::from_datetime(dt).as_str(),
            dt.format("%Y-%m-%d").to_string()
        );
    }

    #[test]
    fn encode_message_with_matches_cloned_encode() {
        let msg = TaskMessage {
            r#type: "email:send".into(),
            payload: b"{\"to\":\"x\"}".to_vec(),
            headers: [("k".to_string(), "v".to_string())].into(),
            id: "id-1".into(),
            queue: "default".into(),
            retry: 25,
            retried: 2,
            error_msg: "old".into(),
            last_failed_at: 100,
            timeout: 1800,
            deadline: 2_000_000_000,
            unique_key: "u".into(),
            group_key: "g".into(),
            retention: 60,
            completed_at: 0,
        };
        let overrides = MessageOverrides {
            retried: Some(3),
            error_msg: Some("boom"),
            last_failed_at: Some(999),
            completed_at: Some(1234),
        };
        let mut expected = msg.clone();
        expected.retried = 3;
        expected.error_msg = "boom".into();
        expected.last_failed_at = 999;
        expected.completed_at = 1234;

        let encoded = encode_message_with(&msg, overrides);
        assert_eq!(encoded, encode_message(&expected));
        assert_eq!(decode_message(&encoded).unwrap(), expected);

        // Clearing error_msg to empty string omits field 7 just like prost.
        let cleared = encode_message_with(
            &msg,
            MessageOverrides {
                error_msg: Some(""),
                ..Default::default()
            },
        );
        let mut expected_cleared = msg.clone();
        expected_cleared.error_msg.clear();
        assert_eq!(cleared, encode_message(&expected_cleared));
        assert_eq!(decode_message(&cleared).unwrap(), expected_cleared);
    }
}
