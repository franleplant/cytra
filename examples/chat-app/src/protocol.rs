//! What crosses a boundary: WebSocket frames between the browser and a
//! room, and the payloads of actor calls and queue jobs.
//!
//! Every server frame about room history carries `v`, the room's version:
//! the highest message `seq` committed so far. A client that logs the `v`
//! of each frame it receives can check that its view never moves back.
use serde::{Deserialize, Serialize};

/// The longest message text, in characters.
pub const MAX_TEXT: usize = 4000;
/// The longest client message id.
pub const MAX_CID: usize = 64;
/// Messages sent per backlog frame.
pub const BACKLOG: i64 = 200;

/// A frame from the browser.
#[derive(Debug, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ClientFrame {
    /// Send me every message after `after` (0 for the latest page).
    Sync { after: i64 },
    /// Post a message. `cid` is chosen by the client and makes resends
    /// idempotent: the room stores each `cid` once.
    Send { cid: String, text: String },
    /// I am typing. Not stored.
    Typing,
}

/// A committed message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Msg {
    pub seq: i64,
    pub cid: String,
    pub user: String,
    pub text: String,
    pub at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<Preview>,
}

/// A link preview, filled in after the message by the preview queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Preview {
    pub url: String,
    pub title: String,
}

/// A frame to the browser.
#[derive(Debug, Serialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ServerFrame<'a> {
    /// The answer to `sync`, oldest first. With `after` 0 it is the newest
    /// page, and `truncated` says older messages exist. Otherwise it is the
    /// next page after `after`; `more` says to sync again from `upto`.
    /// Either way the client now holds every message up to `upto`.
    Backlog { v: i64, upto: i64, messages: &'a [Msg], truncated: bool, more: bool },
    /// A new message, sent to every member.
    Msg { v: i64, msg: &'a Msg },
    /// A resent `cid` the room already stored: only to the sender.
    Ack { v: i64, cid: &'a str, seq: i64 },
    /// A preview attached to message `seq`.
    Preview { v: i64, seq: i64, preview: &'a Preview },
    /// The users with an open connection.
    Presence { online: Vec<String> },
    /// `user` is typing.
    Typing { user: &'a str },
    /// The last frame was refused.
    Error { message: String },
}

impl ServerFrame<'_> {
    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("frames serialize")
    }
}

/// Queue `chat-unread`: tell `users` (offline members) about message `seq`.
#[derive(Debug, Serialize, Deserialize)]
pub struct UnreadJob {
    pub room: String,
    pub seq: i64,
    pub users: Vec<String>,
}

/// Queue `chat-previews`: fetch `url` and attach its title to `seq`.
#[derive(Debug, Serialize, Deserialize)]
pub struct PreviewJob {
    pub room: String,
    pub seq: i64,
    pub url: String,
}

/// `Room.preview`.
#[derive(Debug, Serialize, Deserialize)]
pub struct SetPreview {
    pub seq: i64,
    pub preview: Preview,
}

/// `User.bump`: room `room` has reached `seq`.
#[derive(Debug, Serialize, Deserialize)]
pub struct Bump {
    pub room: String,
    pub seq: i64,
}

/// `User` route `POST /read`: the user has read `room` through `seq`.
#[derive(Debug, Serialize, Deserialize)]
pub struct Read {
    pub room: String,
    pub seq: i64,
}

/// `Room.digest` result, stored by `Directory.digest`.
#[derive(Debug, Serialize, Deserialize)]
pub struct Digest {
    pub room: String,
    pub since_ms: i64,
    pub messages: i64,
    pub authors: i64,
}

/// Room names: 1 to 40 of `a-z 0-9 -`.
pub fn valid_room(name: &str) -> bool {
    (1..=40).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// User names: 1 to 32 of `A-Z a-z 0-9 _ -`.
pub fn valid_user(name: &str) -> bool {
    (1..=32).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The first http(s) URL in `text`, if any.
pub fn first_url(text: &str) -> Option<&str> {
    text.split_whitespace()
        .find(|w| w.starts_with("https://") || w.starts_with("http://"))
        .map(|w| w.trim_end_matches(|c: char| matches!(c, '.' | ',' | ')' | '!' | '?')))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert!(valid_room("general"));
        assert!(valid_room("team-42"));
        assert!(!valid_room("General"));
        assert!(!valid_room(""));
        assert!(!valid_room("a/b"));
        assert!(valid_user("ana_b-2"));
        assert!(!valid_user("ana b"));
    }

    #[test]
    fn urls() {
        assert_eq!(first_url("see https://example.com/x."), Some("https://example.com/x"));
        assert_eq!(first_url("no link"), None);
    }

    #[test]
    fn frames() {
        let msg = Msg { seq: 3, cid: "c".into(), user: "u".into(), text: "hi".into(), at: 1, preview: None };
        let s = ServerFrame::Msg { v: 3, msg: &msg }.encode();
        assert_eq!(s, r#"{"t":"msg","v":3,"msg":{"seq":3,"cid":"c","user":"u","text":"hi","at":1}}"#);
        let f: ClientFrame = serde_json::from_str(r#"{"t":"send","cid":"a","text":"b"}"#).unwrap();
        assert!(matches!(f, ClientFrame::Send { .. }));
        let f: ClientFrame = serde_json::from_str(r#"{"t":"typing"}"#).unwrap();
        assert!(matches!(f, ClientFrame::Typing));
    }
}
