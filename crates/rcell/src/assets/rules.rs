//! `_headers` and `_redirects`, Cloudflare's static-asset rule files.
//!
//! Both are parsed by `rcell deploy` and stored, parsed, in the asset
//! manifest; an invalid file stops the deployment. A rule's URL pattern is a
//! path that may hold `:placeholder`s (one path segment each) and one `*`
//! splat (anything, `/` included), captured as `:splat`. A `_headers`
//! pattern may also be an absolute `https://` URL whose host takes the same
//! syntax. Values and destinations substitute the captures.
//!
//! - `_redirects`: `<from> <to> [status]` per line, first match wins.
//!   301, 302 (the default), 303, 307 and 308 answer with a `Location`;
//!   200 serves the asset at the local path `to` under the original URL.
//! - `_headers`: a pattern line, then indented `Name: value` lines that add
//!   a header and `! Name` lines that remove one. Every matching rule
//!   applies, in order; a header set by several rules is joined with `, `,
//!   except `Set-Cookie`, which is repeated.
//!
//! Patterns match the percent-decoded path. A capture is percent-encoded
//! again when it is substituted (`/` kept as the path separator), so a
//! value can never add a query, a fragment or a control character to a
//! destination or a header, and a local destination never starts with
//! `//` because of a capture. Matching compiles each
//! pattern to an anchored regular expression, which runs in time linear in
//! the path, and paths longer than [`MAX_MATCH_PATH`] match no rule.

use anyhow::{anyhow, bail, Context, Result};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// The largest `_headers` or `_redirects` file accepted.
pub const MAX_FILE_BYTES: usize = 100 * 1024;
/// Cloudflare's `_headers` limits.
pub const MAX_HEADER_RULES: usize = 100;
pub const MAX_HEADER_LINE: usize = 2_000;
/// Cloudflare's `_redirects` limits.
pub const MAX_STATIC_REDIRECTS: usize = 2_000;
pub const MAX_DYNAMIC_REDIRECTS: usize = 100;
pub const MAX_REDIRECT_LINE: usize = 1_000;
/// Requests whose path (or host) is longer than this match no rule
/// (Cloudflare's URL limit is 16 KiB).
pub const MAX_MATCH_PATH: usize = 16 * 1024;

/// What a substituted capture (and a path placed in a `Location`)
/// percent-encodes: controls, space, the characters that end a path (`?`,
/// `#`) or start an escape (`%`), the backslash browsers read as `/`, the
/// other characters a URL path may not hold raw, and every non-ASCII byte.
/// `/` is kept as the path separator.
pub const PATH_ENCODE: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'\\')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

/// `path` percent-encoded for a `Location`, with any run of leading
/// slashes collapsed to one: `//host` would name another origin.
pub fn encode_local_path(path: &str) -> String {
    let encoded: String = utf8_percent_encode(path, PATH_ENCODE).collect();
    match encoded.strip_prefix("//") {
        Some(_) => format!("/{}", encoded.trim_start_matches('/')),
        None => encoded,
    }
}

/// Headers a rule may not touch: the transport owns them.
const PROTECTED: &[&str] = &["connection", "content-length", "transfer-encoding"];

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Lit(String),
    Param(String),
    Splat,
}

/// A compiled URL pattern. It is stored as its source text and compiled
/// again when a deployment record is read.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Pattern {
    source: String,
    host: Option<Vec<Token>>,
    path: Vec<Token>,
    host_re: Option<Regex>,
    path_re: Regex,
}

impl PartialEq for Pattern {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source
    }
}

impl Eq for Pattern {}

impl TryFrom<String> for Pattern {
    type Error = anyhow::Error;
    fn try_from(s: String) -> Result<Self> {
        Pattern::parse(&s, true)
    }
}

impl From<Pattern> for String {
    fn from(p: Pattern) -> String {
        p.source
    }
}

/// Captured values by name (`splat` for `*`).
pub type Captures = HashMap<String, String>;

impl Pattern {
    /// Parse a pattern; `allow_host` admits an absolute `https://` URL.
    pub fn parse(source: &str, allow_host: bool) -> Result<Pattern> {
        let mut names = Vec::new();
        let (host, path) = if let Some(rest) = source.strip_prefix("https://") {
            if !allow_host {
                bail!("a source must be a path starting with '/', not an absolute URL");
            }
            let (host, path) = match rest.find('/') {
                Some(i) => (&rest[..i], &rest[i..]),
                None => (rest, "/"),
            };
            if host.is_empty() || host.contains(['?', '#', '@']) || host.rsplit_once(':').is_some_and(|(_, p)| p.bytes().all(|b| b.is_ascii_digit())) {
                bail!("an absolute pattern needs a host without a port, user, query or fragment");
            }
            (Some(tokens(&host.to_ascii_lowercase(), &mut names)?), path)
        } else if source.starts_with('/') {
            (None, source)
        } else {
            bail!("a pattern must start with '/' or 'https://'");
        };
        if path.contains(['?', '#']) {
            bail!("a pattern cannot hold a query or a fragment");
        }
        let path = tokens(path, &mut names)?;
        let host_re = host.as_deref().map(|h| compile(h, '.')).transpose()?;
        let path_re = compile(&path, '/')?;
        Ok(Pattern { source: source.to_string(), host, path, host_re, path_re })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    /// Whether the pattern has a splat or a placeholder.
    pub fn is_dynamic(&self) -> bool {
        self.host.is_some() || self.path.iter().any(|t| !matches!(t, Token::Lit(_)))
    }

    /// The captures when `host` (lowercase, no port) and `path` (decoded)
    /// match.
    /// Paths and hosts longer than [`MAX_MATCH_PATH`] never match.
    pub fn matches(&self, host: Option<&str>, path: &str) -> Option<Captures> {
        if path.len() > MAX_MATCH_PATH {
            return None;
        }
        let mut caps = Captures::new();
        if let Some(re) = &self.host_re {
            let host = host.filter(|h| h.len() <= MAX_MATCH_PATH)?;
            collect(re, host, &mut caps)?;
        }
        collect(&self.path_re, path, &mut caps)?;
        Some(caps)
    }
}

/// An anchored expression for `tokens`: a placeholder takes one or more
/// characters other than `delim`, a splat takes any, both greedily (the
/// longest capture the rest of the pattern allows, as a backtracking
/// matcher would choose).
fn compile(tokens: &[Token], delim: char) -> Result<Regex> {
    let mut re = String::from("(?s)^");
    let delim = regex::escape(&delim.to_string());
    for t in tokens {
        match t {
            Token::Lit(l) => re.push_str(&regex::escape(l)),
            Token::Param(n) => re.push_str(&format!("(?P<{n}>[^{delim}]+)")),
            Token::Splat => re.push_str("(?P<splat>.*)"),
        }
    }
    re.push('$');
    Regex::new(&re).context("compiling the pattern")
}

/// Match `s` against `re` and add its named captures to `caps`. Only the
/// captures of a successful match are copied.
fn collect(re: &Regex, s: &str, caps: &mut Captures) -> Option<()> {
    let m = re.captures(s)?;
    for name in re.capture_names().flatten() {
        if let Some(v) = m.name(name) {
            caps.insert(name.to_string(), v.as_str().to_string());
        }
    }
    Some(())
}

fn is_name_start(c: char) -> bool {
    c.is_ascii_alphabetic()
}

fn is_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn tokens(s: &str, names: &mut Vec<String>) -> Result<Vec<Token>> {
    let mut out = Vec::new();
    let mut lit = String::new();
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        let token = if c == '*' {
            Some(("splat".to_string(), Token::Splat))
        } else if c == ':' && chars.peek().copied().is_some_and(is_name_start) {
            let mut name = String::new();
            while let Some(&n) = chars.peek().filter(|n| is_name_char(**n)) {
                name.push(n);
                chars.next();
            }
            Some((name.clone(), Token::Param(name)))
        } else {
            lit.push(c);
            None
        };
        if let Some((name, token)) = token {
            if names.contains(&name) {
                bail!(if token == Token::Splat || name == "splat" {
                    "a pattern may hold only one splat".to_string()
                } else {
                    format!("placeholder :{name} appears twice")
                });
            }
            names.push(name);
            if !lit.is_empty() {
                out.push(Token::Lit(std::mem::take(&mut lit)));
            }
            out.push(token);
        }
    }
    if !lit.is_empty() {
        out.push(Token::Lit(lit));
    }
    Ok(out)
}

/// Replace each `:name` in `template` by its capture, percent-encoded with
/// [`PATH_ENCODE`] (captures come from the decoded path); unknown names
/// stay.
pub fn substitute(template: &str, caps: &Captures) -> String {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        if c != ':' || !chars.peek().copied().is_some_and(is_name_start) {
            out.push(c);
            continue;
        }
        let mut name = String::new();
        while let Some(&n) = chars.peek().filter(|n| is_name_char(**n)) {
            name.push(n);
            chars.next();
        }
        match caps.get(&name) {
            Some(v) => out.extend(utf8_percent_encode(v, PATH_ENCODE)),
            None => {
                out.push(':');
                out.push_str(&name);
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// _redirects
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedirectRule {
    pub from: Pattern,
    pub to: String,
    pub status: u16,
}

/// What the first matching `_redirects` rule asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Redirected {
    /// Answer `status` with this `Location`.
    Location { status: u16, location: String },
    /// Serve the asset at this path (status 200).
    Rewrite(String),
}

pub fn parse_redirects(text: &str) -> Result<Vec<RedirectRule>> {
    if text.len() > MAX_FILE_BYTES {
        bail!("_redirects is {} bytes; the limit is {MAX_FILE_BYTES}", text.len());
    }
    let mut rules = Vec::new();
    let (mut statics, mut dynamics) = (0usize, 0usize);
    for (i, line) in text.lines().enumerate() {
        let n = i + 1;
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let rule = parse_redirect(line).with_context(|| format!("_redirects line {n}: {line:?}"))?;
        if rule.from.is_dynamic() {
            dynamics += 1;
        } else {
            statics += 1;
        }
        if statics > MAX_STATIC_REDIRECTS {
            bail!("_redirects line {n}: more than {MAX_STATIC_REDIRECTS} static rules");
        }
        if dynamics > MAX_DYNAMIC_REDIRECTS {
            bail!("_redirects line {n}: more than {MAX_DYNAMIC_REDIRECTS} dynamic rules (with a splat or a placeholder)");
        }
        rules.push(rule);
    }
    Ok(rules)
}

fn parse_redirect(line: &str) -> Result<RedirectRule> {
    if line.len() > MAX_REDIRECT_LINE {
        bail!("the line is longer than {MAX_REDIRECT_LINE} characters");
    }
    if line.chars().any(|c| c.is_control() && c != '\t') {
        bail!("the line holds a control character");
    }
    let parts: Vec<&str> = line.split_whitespace().collect();
    let (from, to, status) = match parts[..] {
        [from, to] => (from, to, 302),
        [from, to, status] => {
            let status = status.parse().map_err(|_| anyhow!("status {status:?} is not a number"))?;
            (from, to, status)
        }
        _ => bail!("expected `<from> <to> [status]`"),
    };
    if ![200, 301, 302, 303, 307, 308].contains(&status) {
        bail!("status {status} is not one of 200, 301, 302, 303, 307, 308");
    }
    let from = Pattern::parse(from, false)?;
    let local = to.starts_with('/');
    if status == 200 && !local {
        bail!("a 200 rewrite needs a local destination starting with '/'");
    }
    if !local && !is_http_url(to) {
        bail!("the destination must start with '/' or be an http(s) URL");
    }
    Ok(RedirectRule { from, to: to.to_string(), status })
}

fn is_http_url(s: &str) -> bool {
    let rest = s.strip_prefix("https://").or_else(|| s.strip_prefix("http://"));
    rest.is_some_and(|r| {
        let host = &r[..r.find(['/', '?', '#']).unwrap_or(r.len())];
        !host.is_empty()
    })
}

/// The first rule matching `path` (decoded), applied. A rewrite's path is
/// decoded again for the lookup; a `Location` keeps the encoded captures,
/// and a local destination never starts with `//` because of a capture.
pub fn redirect(rules: &[RedirectRule], host: Option<&str>, path: &str) -> Option<Redirected> {
    rules.iter().find_map(|r| {
        let caps = r.from.matches(host, path)?;
        let to = substitute(&r.to, &caps);
        Some(if r.status == 200 {
            let end = to.find(['?', '#']).unwrap_or(to.len());
            let decoded = percent_encoding::percent_decode_str(&to[..end]).decode_utf8_lossy();
            Redirected::Rewrite(decoded.into_owned())
        } else {
            let location = if r.to.starts_with('/') && !r.to.starts_with("//") && to.starts_with("//") {
                format!("/{}", to.trim_start_matches('/'))
            } else {
                to
            };
            Redirected::Location { status: r.status, location }
        })
    })
}

// ---------------------------------------------------------------------------
// _headers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderRule {
    pub pattern: Pattern,
    pub ops: Vec<HeaderOp>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HeaderOp {
    /// Add `name: value` (lowercase name; the value may use captures).
    Set { name: String, value: String },
    /// `! Name`: remove the header.
    Remove { name: String },
}

pub fn parse_headers(text: &str) -> Result<Vec<HeaderRule>> {
    if text.len() > MAX_FILE_BYTES {
        bail!("_headers is {} bytes; the limit is {MAX_FILE_BYTES}", text.len());
    }
    let mut rules: Vec<HeaderRule> = Vec::new();
    for (i, raw) in text.lines().enumerate() {
        let n = i + 1;
        let ctx = || format!("_headers line {n}: {:?}", raw.trim());
        if raw.len() > MAX_HEADER_LINE {
            bail!("_headers line {n}: longer than {MAX_HEADER_LINE} characters");
        }
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if !raw.starts_with(char::is_whitespace) {
            if rules.len() >= MAX_HEADER_RULES {
                bail!("_headers line {n}: more than {MAX_HEADER_RULES} rules");
            }
            let pattern = Pattern::parse(line, true).with_context(ctx)?;
            rules.push(HeaderRule { pattern, ops: Vec::new() });
            continue;
        }
        let rule = rules
            .last_mut()
            .ok_or_else(|| anyhow!("a header line must follow an unindented URL pattern"))
            .with_context(ctx)?;
        let op = if let Some(name) = line.strip_prefix('!') {
            HeaderOp::Remove { name: header_name(name).with_context(ctx)? }
        } else {
            let (name, value) = line
                .split_once(':')
                .ok_or_else(|| anyhow!("expected `Name: value` or `! Name`"))
                .with_context(ctx)?;
            let value = value.trim();
            if value.chars().any(|c| c.is_control() && c != '\t') {
                return Err(anyhow!("the value holds a control character")).with_context(ctx);
            }
            HeaderOp::Set { name: header_name(name).with_context(ctx)?, value: value.to_string() }
        };
        rule.ops.push(op);
    }
    Ok(rules)
}

fn header_name(name: &str) -> Result<String> {
    let name = name.trim();
    let token = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
    if name.is_empty() || !name.chars().all(token) {
        bail!("{name:?} is not a valid header name");
    }
    let name = name.to_ascii_lowercase();
    if PROTECTED.contains(&name.as_str()) {
        bail!("a rule cannot change {name}");
    }
    Ok(name)
}

/// Apply every rule matching the request (`host`, decoded `path`) to a
/// response's headers. The first rule that sets a header replaces the
/// default value; later ones append to it (`Set-Cookie` is repeated).
pub fn apply_headers(rules: &[HeaderRule], host: Option<&str>, path: &str, headers: &mut Vec<(String, String)>) {
    let mut touched: Vec<String> = Vec::new();
    for rule in rules {
        let Some(caps) = rule.pattern.matches(host, path) else { continue };
        for op in &rule.ops {
            match op {
                HeaderOp::Remove { name } => {
                    headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
                    if !touched.contains(name) {
                        touched.push(name.clone());
                    }
                }
                HeaderOp::Set { name, value } => {
                    let value = substitute(value, &caps);
                    if !touched.contains(name) {
                        touched.push(name.clone());
                        headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
                    }
                    // Set-Cookie cannot be folded into one comma-joined
                    // value (RFC 9110 section 5.3): each is its own line.
                    let existing = match name.as_str() {
                        "set-cookie" => None,
                        _ => headers.iter_mut().find(|(k, _)| k.eq_ignore_ascii_case(name)),
                    };
                    match existing {
                        Some((_, v)) => {
                            v.push_str(", ");
                            v.push_str(&value);
                        }
                        None => headers.push((name.clone(), value)),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(p: &str, path: &str) -> Option<Vec<(String, String)>> {
        let mut v: Vec<_> = Pattern::parse(p, true).unwrap().matches(None, path)?.into_iter().collect();
        v.sort();
        Some(v)
    }

    fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
        v.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
    }

    #[test]
    fn patterns_match_splats_and_placeholders() {
        assert_eq!(caps("/about", "/about"), Some(vec![]));
        assert_eq!(caps("/about", "/about/"), None);
        assert_eq!(caps("/blog/*", "/blog/a/b"), Some(pairs(&[("splat", "a/b")])));
        assert_eq!(caps("/blog/*", "/blog/"), Some(pairs(&[("splat", "")])));
        assert_eq!(caps("/blog/*", "/blog"), None);
        assert_eq!(caps("/*", "/x.css"), Some(pairs(&[("splat", "x.css")])));
        assert_eq!(
            caps("/u/:id/posts/:post", "/u/7/posts/hello"),
            Some(pairs(&[("id", "7"), ("post", "hello")]))
        );
        // A placeholder is one non-empty segment.
        assert_eq!(caps("/u/:id", "/u/7/8"), None);
        assert_eq!(caps("/u/:id", "/u/"), None);
        assert_eq!(caps("/*.js", "/a/b.js"), Some(pairs(&[("splat", "a/b")])));
        assert_eq!(caps("/:name.html", "/x.y.html"), Some(pairs(&[("name", "x.y")])));
        assert_eq!(caps("/:a/*", "/x/y/z"), Some(pairs(&[("a", "x"), ("splat", "y/z")])));

        let host = Pattern::parse("https://:sub.example.com/*", true).unwrap();
        let m = host.matches(Some("blog.example.com"), "/p").unwrap();
        assert_eq!((m["sub"].as_str(), m["splat"].as_str()), ("blog", "p"));
        assert!(host.matches(Some("example.com"), "/p").is_none());
        assert!(host.matches(None, "/p").is_none());

        for bad in ["about", "/a/*/*", "/:x/:x", "/*/:splat", "/a?x=1", "https://h:8080/", "http://h/x"] {
            assert!(Pattern::parse(bad, true).is_err(), "{bad}");
        }
        assert!(Pattern::parse("https://h/x", false).is_err());
    }

    #[test]
    fn matching_a_long_path_is_linear() {
        // The full set of dynamic rules against a path near the cap, five
        // times. A backtracking matcher copying each candidate prefix
        // spent about 1.4 s (10 GB of copies) on this.
        let text: String = (0..MAX_DYNAMIC_REDIRECTS).map(|i| format!("/*/download{i} /x\n")).collect();
        let rules = parse_redirects(&text).unwrap();
        let long = format!("/{}", "a/".repeat(7 * 1024));
        assert!(long.len() <= MAX_MATCH_PATH);
        let t = std::time::Instant::now();
        for _ in 0..5 {
            assert!(redirect(&rules, None, &long).is_none());
        }
        let p = Pattern::parse("/files/*/download", true).unwrap();
        let multi = Pattern::parse("/:a-:b-:c-:d/*/x", true).unwrap();
        let dashes = format!("/{}", "-".repeat(8 * 1024));
        assert!(multi.matches(None, &dashes).is_none());
        assert!(t.elapsed() < std::time::Duration::from_secs(1), "{:?}", t.elapsed());
        // A match still captures, and over-long paths match nothing.
        let ok = format!("/files/{}/download", "x".repeat(1000));
        assert_eq!(p.matches(None, &ok).unwrap()["splat"].len(), 1000);
        let over = format!("/files/{}/download", "x".repeat(MAX_MATCH_PATH));
        assert!(p.matches(None, &over).is_none());
    }

    #[test]
    fn substitution() {
        let c: Captures = [("splat".to_string(), "a/b".to_string()), ("id".to_string(), "7".to_string())].into();
        assert_eq!(substitute("/new/:splat?u=:id", &c), "/new/a/b?u=7");
        assert_eq!(substitute("/x/:unknown/:", &c), "/x/:unknown/:");
        assert_eq!(substitute("https://h.example/:id", &c), "https://h.example/7");
    }

    #[test]
    fn captures_are_encoded_on_substitution() {
        let rules = parse_redirects("/r/* /:splat 302\n/u/:id /people/:id 301\n/p/* /pages/:splat 200\n").unwrap();
        let loc = |p: &str| match redirect(&rules, None, p) {
            Some(Redirected::Location { location, .. }) => location,
            other => panic!("{p}: {other:?}"),
        };
        // `/r/%2Fevil.com` decodes to `/r//evil.com`: no protocol-relative
        // Location (an open redirect).
        assert_eq!(loc("/r//evil.com"), "/evil.com");
        assert_eq!(loc("/r///evil.com/x"), "/evil.com/x");
        assert_eq!(loc("/r/\\evil.com"), "/%5Cevil.com");
        // `%3F`, `%23` and CR LF in a capture stay inside the path.
        assert_eq!(loc("/r/a?b=1#c"), "/a%3Fb=1%23c");
        assert_eq!(loc("/u/x\r\nSet-Cookie: a=b"), "/people/x%0D%0ASet-Cookie:%20a=b");
        assert_eq!(loc("/r/caf\u{e9}/%41"), "/caf%C3%A9/%2541");
        // A splat keeps its `/` separators.
        assert_eq!(loc("/r/a/b/c"), "/a/b/c");
        // A rewrite looks up the decoded path, with no query cut out of it.
        assert_eq!(redirect(&rules, None, "/p/a?b#c"), Some(Redirected::Rewrite("/pages/a?b#c".into())));
        // Header values substitute the encoded capture: no CR LF.
        let h = parse_headers("/h/*\n  X-Path: :splat\n").unwrap();
        let mut out = Vec::new();
        apply_headers(&h, None, "/h/a\r\nx: y", &mut out);
        assert_eq!(out, pairs(&[("x-path", "a%0D%0Ax:%20y")]));
        // A destination the author wrote with `//` is theirs to keep.
        let own = parse_redirects("/cdn/* //cdn.example/:splat 301\n").unwrap();
        assert_eq!(
            redirect(&own, None, "/cdn/a.js"),
            Some(Redirected::Location { status: 301, location: "//cdn.example/a.js".into() })
        );
        assert_eq!(encode_local_path("//evil.com/a b"), "/evil.com/a%20b");
    }

    #[test]
    fn redirects_parse_and_first_match_wins() {
        let rules = parse_redirects(
            "# comment\n\
             /home / 301\n\
             /old /new\n\
             /blog/* /posts/:splat 308\n\
             /u/:id/profile /people/:id 200\n\
             /blog/special /nope 301\n\
             /ext https://example.com/x 302\n\
             \n",
        )
        .unwrap();
        assert_eq!(rules.len(), 6);
        assert_eq!(rules[1].status, 302, "302 is the default");
        let r = |p| redirect(&rules, None, p);
        assert_eq!(r("/home"), Some(Redirected::Location { status: 301, location: "/".into() }));
        assert_eq!(r("/old"), Some(Redirected::Location { status: 302, location: "/new".into() }));
        assert_eq!(r("/blog/special"), Some(Redirected::Location { status: 308, location: "/posts/special".into() }));
        assert_eq!(r("/u/ana/profile"), Some(Redirected::Rewrite("/people/ana".into())));
        assert_eq!(r("/ext"), Some(Redirected::Location { status: 302, location: "https://example.com/x".into() }));
        assert_eq!(r("/other"), None);
    }

    #[test]
    fn redirects_reject_invalid_lines() {
        for (bad, why) in [
            ("/a", "expected"),
            ("/a /b 301 extra", "expected"),
            ("/a /b 404", "not one of"),
            ("/a /b abc", "not a number"),
            ("/a https://x.example/ 200", "local destination"),
            ("/a ftp://x 301", "destination"),
            ("a /b", "start with"),
            ("https://h.example/a /b", "absolute URL"),
            ("/a/*/* /b", "one splat"),
            ("/a /b\u{1}", "control character"),
        ] {
            let e = format!("{:#}", parse_redirects(&format!("# x\n{bad}\n")).unwrap_err());
            assert!(e.contains("line 2") && e.contains(why), "{bad}: {e}");
        }
        let long = format!("/{} /b", "a".repeat(MAX_REDIRECT_LINE));
        assert!(parse_redirects(&long).is_err());
    }

    #[test]
    fn redirect_limits() {
        let statics: String = (0..MAX_STATIC_REDIRECTS).map(|i| format!("/s{i} /t\n")).collect();
        let dynamics: String = (0..MAX_DYNAMIC_REDIRECTS).map(|i| format!("/d{i}/* /t\n")).collect();
        let ok = format!("{statics}{dynamics}");
        assert_eq!(parse_redirects(&ok).unwrap().len(), MAX_STATIC_REDIRECTS + MAX_DYNAMIC_REDIRECTS);
        let e = parse_redirects(&format!("{dynamics}/x/* /t\n")).unwrap_err().to_string();
        assert!(e.contains("dynamic"), "{e}");
        let e = parse_redirects(&format!("{statics}/x /t\n")).unwrap_err().to_string();
        assert!(e.contains("static"), "{e}");
    }

    #[test]
    fn headers_parse_and_apply() {
        let rules = parse_headers(
            "# all files\n\
             /*\n  X-Frame-Options: DENY\n  X-Robots-Tag: noindex\n\
             \n\
             /assets/*\n  Cache-Control: public, max-age=31536000, immutable\n  ! X-Robots-Tag\n\
             /u/:id\n  X-User: :id\n  Link: </a.css>; rel=preload\n\
             /*\n  Link: </b.js>; rel=preload\n",
        )
        .unwrap();
        assert_eq!(rules.len(), 4);
        assert_eq!(rules[1].ops[1], HeaderOp::Remove { name: "x-robots-tag".into() });

        let base = || pairs(&[("etag", "\"e\""), ("cache-control", "public, max-age=0, must-revalidate")]);
        let mut h = base();
        apply_headers(&rules, None, "/assets/app.js", &mut h);
        let get = |h: &[(String, String)], k: &str| h.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
        assert_eq!(get(&h, "cache-control").as_deref(), Some("public, max-age=31536000, immutable"));
        assert_eq!(get(&h, "x-frame-options").as_deref(), Some("DENY"));
        assert_eq!(get(&h, "x-robots-tag"), None, "removed by the later rule");
        assert_eq!(get(&h, "etag").as_deref(), Some("\"e\""));

        let mut h = base();
        apply_headers(&rules, None, "/u/7", &mut h);
        assert_eq!(get(&h, "x-user").as_deref(), Some("7"));
        assert_eq!(get(&h, "link").as_deref(), Some("</a.css>; rel=preload, </b.js>; rel=preload"));
        assert_eq!(get(&h, "cache-control").as_deref(), Some("public, max-age=0, must-revalidate"));

        // Set-Cookie is repeated, never joined with `, `; a rule that sets
        // it first still replaces the defaults.
        let cookies = parse_headers("/*\n  Set-Cookie: a=1; Path=/\n/c\n  Set-Cookie: b=2; Expires=Wed, 21 Oct 2026 07:28:00 GMT\n").unwrap();
        let mut h = pairs(&[("set-cookie", "old=1")]);
        apply_headers(&cookies, None, "/c", &mut h);
        assert_eq!(
            h,
            pairs(&[("set-cookie", "a=1; Path=/"), ("set-cookie", "b=2; Expires=Wed, 21 Oct 2026 07:28:00 GMT")])
        );

        let host = parse_headers("https://:s.example.com/*\n  X-Site: :s\n").unwrap();
        let mut h = Vec::new();
        apply_headers(&host, Some("docs.example.com"), "/x", &mut h);
        assert_eq!(h, pairs(&[("x-site", "docs")]));
    }

    #[test]
    fn headers_reject_invalid_files() {
        for (bad, why) in [
            ("  X-A: b\n", "must follow"),
            ("/a\n  X-A b\n", "expected"),
            ("/a\n  Bad Name: b\n", "valid header name"),
            ("/a\n  Content-Length: 3\n", "cannot change"),
            ("/a\n  ! Transfer-Encoding\n", "cannot change"),
            ("a\n  X-A: b\n", "start with"),
            ("/a\n  X-A: b\u{1}\n", "control"),
        ] {
            let e = format!("{:#}", parse_headers(bad).unwrap_err());
            assert!(e.contains("line") && e.contains(why), "{bad:?}: {e}");
        }
        let many: String = (0..=MAX_HEADER_RULES).map(|i| format!("/p{i}\n  X-A: b\n")).collect();
        assert!(parse_headers(&many).unwrap_err().to_string().contains("rules"));
    }

    #[test]
    fn rules_round_trip_through_the_manifest() {
        let rules = parse_redirects("/blog/* /posts/:splat 301\n").unwrap();
        let json = serde_json::to_string(&rules).unwrap();
        assert!(json.contains("\"/blog/*\""), "{json}");
        let back: Vec<RedirectRule> = serde_json::from_str(&json).unwrap();
        assert_eq!(back, rules);
        let headers = parse_headers("/*\n  X-A: b\n  ! X-B\n").unwrap();
        let back: Vec<HeaderRule> = serde_json::from_str(&serde_json::to_string(&headers).unwrap()).unwrap();
        assert_eq!(back, headers);
    }
}
