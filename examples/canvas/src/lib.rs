//! A shared pixel canvas on rcell: 256x256 pixels in 16 tiles, each tile a
//! cell, painted live by anyone with the page open.
//!
//! Actors (cells, one writer each):
//!   Tile:<x-y>    64x64 pixels, their paint log, viewers' WebSockets
//!   Board:main    pixels painted per user, fed by a queue
//!
//! The worker routes HTTP and consumes the credits queue:
//!   *    /api/tiles/<x-y>/<rest>   forwarded to Tile:<x-y> as /<rest>
//!   GET  /api/board                the leaderboard
//!   queue canvas-credits           Board.credit, in batches
//!
//! Everything else is a static asset. There is no authentication.
mod board;
mod protocol;
mod tile;

use protocol::*;
use rcell_sdk::prelude::*;

fn forward(stub: ActorStub, mut req: Request, rest: &[&str]) -> Result<Response> {
    let query = req.url.split_once('?').map(|(_, q)| format!("?{q}")).unwrap_or_default();
    req.url = format!("/{}{query}", rest.join("/"));
    stub.fetch(req)
}

struct App;

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match segs.as_slice() {
            ["api", "tiles", tile, rest @ ..] if parse_tile(tile).is_some() => forward(actor("Tile", *tile), req, rest),
            ["api", "board"] => forward(actor("Board", "main"), req, &["top"]),
            ["api", ..] => Ok(Response::new(404, "no such API route")),
            _ => Assets::new("ASSETS").fetch(req),
        }
    }

    fn queue(batch: MessageBatch) -> Result<()> {
        if batch.queue != "canvas-credits" {
            log::error(format!("unexpected queue {}", batch.queue));
            batch.ack_all();
            return Ok(());
        }
        let mut credits = Vec::new();
        for m in &batch.messages {
            match m.json::<Credit>() {
                Ok(c) => credits.push(c),
                Err(e) => {
                    log::warn(format!("bad credit {}: {e}", m.id));
                    m.ack();
                }
            }
        }
        // One call for the batch. Credits are keyed, so a retry is harmless.
        match actor("Board", "main").call_json::<_, i64>("credit", &credits) {
            Ok(_) => batch.ack_all(),
            Err(e) => {
                log::warn(format!("credit batch: {e}"));
                batch.retry_all();
            }
        }
        Ok(())
    }
}

rcell_sdk::app!(worker = App, actors = [tile::Tile, board::Board]);
