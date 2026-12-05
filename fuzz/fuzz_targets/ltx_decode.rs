//! celld-ltx's decoders on arbitrary bytes: an object read from a bucket
//! may be anything, and decoding must fail cleanly, never panic. A file
//! that decodes must also survive a decode of its pages.
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(f) = celld_ltx::ltx::decode_file(data) {
        let _ = celld_ltx::ltx::decode_file_pages(data);
        let _ = f;
    }
    let _ = celld_ltx::ltx::decode_database_image(data);
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = celld_ltx::ltx::parse_filename(s);
        let _ = celld_ltx::parse_txid(s);
        let _ = celld_ltx::parse_pos(s);
    }
});
