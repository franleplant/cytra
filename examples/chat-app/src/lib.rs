//! A chat app built on cytra: rooms, unread counts, link previews and an
//! hourly digest, with a web UI served from `public/`.
//!
//! Actors (cells, one writer each):
//!   Room:<name>       history, members, WebSocket connections
//!   User:<name>       per-room unread state
//!   Directory:main    the room list and the hourly digests
//!
//! The worker routes HTTP, consumes two queues and runs the cron job:
//!   GET  /api/rooms                      the directory
//!   *    /api/rooms/<room>/<rest>        forwarded to Room:<room> as /<rest>
//!   *    /api/users/<user>/<rest>        forwarded to User:<user> as /<rest>
//!   queue chat-unread                    User.bump for each offline member
//!   queue chat-previews                  fetch a link, then Room.preview
//!   cron  0 * * * *                      Room.digest for every room
//!
//! Everything else is a static asset; unknown navigations get index.html.
//! There is no authentication: the user name is whatever the client says.
mod directory;
mod protocol;
mod room;
mod user;

use protocol::*;
use cytra_sdk::prelude::*;

/// Forward `req` to `stub`, rewriting its path to `/<rest>` and keeping the
/// query string.
fn forward(stub: ActorStub, mut req: Request, rest: &[&str]) -> Result<Response> {
    let query = req.url.split_once('?').map(|(_, q)| format!("?{q}")).unwrap_or_default();
    req.url = format!("/{}{query}", rest.join("/"));
    stub.fetch(req)
}

fn directory() -> ActorStub {
    actor("Directory", "main")
}

/// Pull `<title>` out of an HTML page.
fn html_title(html: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let open = lower.find("<title")?;
    let start = open + lower[open..].find('>')? + 1;
    let end = start + lower[start..].find("</title")?;
    let raw = html[start..end].split_whitespace().collect::<Vec<_>>().join(" ");
    let title = raw
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'");
    let title: String = title.chars().take(200).collect();
    (!title.is_empty()).then_some(title)
}

struct App;

impl App {
    fn unread(batch: &MessageBatch) {
        for m in &batch.messages {
            let done = m.json::<UnreadJob>().and_then(|job| {
                let bump = Bump { room: job.room, seq: job.seq };
                for user in &job.users {
                    actor("User", user.as_str()).call_json::<_, ()>("bump", &bump)?;
                }
                Ok(())
            });
            // Bumps only raise a maximum, so a retry repeats them harmlessly.
            match done {
                Ok(()) => m.ack(),
                Err(e) => {
                    log::warn(format!("unread job {}: {e}", m.id));
                    m.retry();
                }
            }
        }
    }

    fn previews(batch: &MessageBatch) {
        for m in &batch.messages {
            let job: PreviewJob = match m.json() {
                Ok(j) => j,
                Err(e) => {
                    log::warn(format!("bad preview job {}: {e}", m.id));
                    m.ack();
                    continue;
                }
            };
            let title = match fetch(Request::get(job.url.clone()).with_header("accept", "text/html")) {
                Ok(resp) if resp.status == 200 => resp.text_body().ok().and_then(|b| html_title(&b)),
                Ok(_) => None,
                Err(e) if m.attempts < 3 => {
                    log::info(format!("preview {} failed, retrying: {e}", job.url));
                    m.retry_after(5);
                    continue;
                }
                Err(_) => None,
            };
            if let Some(title) = title {
                let set = SetPreview { seq: job.seq, preview: Preview { url: job.url, title } };
                if let Err(e) = actor("Room", job.room.as_str()).call_json::<_, ()>("preview", &set) {
                    log::warn(format!("preview for {}#{}: {e}", job.room, job.seq));
                    m.retry();
                    continue;
                }
            }
            m.ack();
        }
    }
}

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match segs.as_slice() {
            ["api", "rooms"] => forward(directory(), req, &["rooms"]),
            ["api", "rooms", room, rest @ ..] if valid_room(room) => forward(actor("Room", *room), req, rest),
            ["api", "users", user, rest @ ..] if valid_user(user) => forward(actor("User", *user), req, rest),
            ["api", ..] => Ok(Response::new(404, "no such API route")),
            _ => Assets::new("ASSETS").fetch(req),
        }
    }

    fn queue(batch: MessageBatch) -> Result<()> {
        match batch.queue.as_str() {
            "chat-unread" => Self::unread(&batch),
            "chat-previews" => Self::previews(&batch),
            other => {
                log::error(format!("unexpected queue {other}"));
                batch.ack_all();
            }
        }
        Ok(())
    }

    fn scheduled(_cron: &str, at_ms: i64) -> Result<()> {
        let since = at_ms - 3_600_000;
        let rooms: Vec<String> = directory().call_json("list", &())?;
        for room in rooms {
            let d: Digest = actor("Room", room.as_str()).call_json("digest", &since)?;
            directory().call_json::<_, ()>("digest", &d)?;
        }
        Ok(())
    }
}

cytra_sdk::app!(worker = App, actors = [room::Room, user::User, directory::Directory]);

#[cfg(test)]
mod tests {
    use super::html_title;

    #[test]
    fn titles() {
        assert_eq!(html_title("<html><TITLE>\n A &amp; B </TITLE>").as_deref(), Some("A & B"));
        assert_eq!(html_title("<title></title>"), None);
        assert_eq!(html_title("no title"), None);
    }
}
