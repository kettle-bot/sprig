//! Allowlist check for SVG uploads (Kettle #542).
//!
//! A port of Kettle's `hostd/internal/svgsafe` (Go). It never rewrites: a file
//! that passes is uploaded byte-for-byte, so an embedded C2PA manifest's hard
//! binding over the bytes stays intact. Anything outside the allowlist is
//! refused with the same stable code the Go validator returns; the shared
//! fixture corpus in `tests/fixtures/svg` (a copy of Kettle's `fixtures/svg`)
//! pins every code.
//!
//! The relay stores an SVG on its generic file path (sniffed as `text/xml` or
//! `application/octet-stream`) and serves it as an attachment, so this check is
//! the gate for what a user who downloads the file and opens it in a browser
//! will run. It is an allowlist of elements, attributes and CSS, and every URL
//! reference must point inside the document.
//!
//! The XML tokenizer mirrors Go's `encoding/xml` (`Decoder.RawToken` in strict
//! mode, no entities beyond the five predefined ones) so both validators see
//! the same tokens. One intended difference: XML names must be ASCII here,
//! where Go accepts any Unicode name character. Generated SVGs carry none, and
//! the difference only ever refuses a file Go would pass.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::rc::Rc;

use base64::Engine as _;

/// Byte cap, checked before anything is parsed.
pub const MAX_BYTES: usize = 4 << 20;
/// Element cap (and an upper bound on `<` before the parse).
pub const MAX_ELEMENTS: usize = 50_000;
/// Nesting cap, checked before an element is descended into.
pub const MAX_DEPTH: usize = 32;
/// Cap on one decoded attribute value (a long path `d` is the usual big one).
pub const MAX_ATTR_BYTES: usize = 1 << 20;
/// Cap on prefixed namespace declarations in one document.
pub const MAX_NAMESPACE_DECLS: usize = 64;

const NS_SVG: &str = "http://www.w3.org/2000/svg";
const NS_XLINK: &str = "http://www.w3.org/1999/xlink";
const NS_XML: &str = "http://www.w3.org/XML/1998/namespace";
const NS_XMLNS: &str = "http://www.w3.org/2000/xmlns/";
const NS_C2PA: &str = "http://c2pa.org/manifest";

/// The whitespace XML, CSS and URL parsers strip. Unicode spaces such as NBSP
/// are not: a browser keeps them, so "&#xA0;#b" is a relative path.
const ASCII_SPACE: &[char] = &[' ', '\t', '\n', '\x0c', '\r'];

/// Refusal codes, identical to the Go validator's.
pub mod code {
    pub const TOO_LARGE: &str = "too_large";
    pub const TOO_MANY_ELEMENTS: &str = "too_many_elements";
    pub const TOO_DEEP: &str = "too_deep";
    pub const ENCODING: &str = "encoding";
    pub const PARSE: &str = "parse_error";
    pub const DOCTYPE: &str = "doctype";
    pub const PROC_INST: &str = "processing_instruction";
    pub const ROOT: &str = "root_not_svg";
    pub const ELEMENT: &str = "element_not_allowed";
    pub const ATTRIBUTE: &str = "attribute_not_allowed";
    pub const HREF: &str = "href_not_local";
    pub const DATA_URI: &str = "data_uri";
    pub const URL: &str = "url_not_local";
    pub const CSS: &str = "css_not_allowed";
    pub const TEXT: &str = "text_not_allowed";
    pub const METADATA: &str = "metadata_not_allowed";
    pub const C2PA: &str = "c2pa_invalid";
    pub const ATTRIBUTE_TOO_LARGE: &str = "attribute_too_large";
    pub const COMMENT: &str = "comment_not_allowed";
    pub const NAMESPACE: &str = "namespace_not_allowed";
}

/// Why a file was refused. `detail` names the element or attribute; it never
/// carries file content beyond a short name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub detail: String,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.detail.is_empty() {
            f.write_str(self.code)
        } else {
            write!(f, "{}: {}", self.code, self.detail)
        }
    }
}

impl std::error::Error for Refusal {}

fn refuse(code: &'static str, detail: &str) -> Refusal {
    let mut end = detail.len().min(64);
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    Refusal {
        code,
        detail: detail[..end].to_string(),
    }
}

/// A file that passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Checked {
    /// The file carries a C2PA manifest (`metadata/c2pa:manifest`, valid
    /// base64 starting with a JUMBF box). Its signature is NOT verified.
    pub c2pa_present: bool,
}

/// Namespaces a prefix may be bound to. Elements are never prefixed (bar the
/// C2PA manifest), so a prefix only ever names xlink attributes, the
/// manifest, or an SVG name that the element and attribute checks refuse.
const PREFIX_NAMESPACES: &[&str] = &[NS_SVG, NS_XLINK, NS_XML, NS_C2PA];

/// Rendered elements and containers. Nothing here loads a resource, runs
/// script, animates or references another document.
const ELEMENTS: &[&str] = &[
    "svg",
    "g",
    "defs",
    "path",
    "rect",
    "circle",
    "ellipse",
    "line",
    "polyline",
    "polygon",
    "text",
    "tspan",
    "linearGradient",
    "radialGradient",
    "stop",
    "clipPath",
    "mask",
    "title",
    "desc",
    "metadata",
];

/// Elements whose text content means something. Elsewhere only whitespace.
const TEXT_ELEMENTS: &[&str] = &["text", "tspan", "title", "desc"];

/// Elements that may carry href / xlink:href, and only to a local #id.
const HREF_ELEMENTS: &[&str] = &["linearGradient", "radialGradient"];

/// Unnamespaced attributes allowed on any allowed element.
const ATTRS: &[&str] = &[
    "id",
    "class",
    "style",
    "d",
    "transform",
    "viewBox",
    "width",
    "height",
    "x",
    "y",
    "x1",
    "y1",
    "x2",
    "y2",
    "cx",
    "cy",
    "r",
    "rx",
    "ry",
    "fx",
    "fy",
    "fr",
    "points",
    "pathLength",
    "version",
    "preserveAspectRatio",
    "offset",
    "gradientUnits",
    "gradientTransform",
    "spreadMethod",
    "clipPathUnits",
    "maskUnits",
    "maskContentUnits",
    "dx",
    "dy",
    "rotate",
    "textLength",
    "lengthAdjust",
];

/// Presentation properties: allowed as attributes and as style declarations.
const PROPS: &[&str] = &[
    "fill",
    "fill-opacity",
    "fill-rule",
    "stroke",
    "stroke-width",
    "stroke-opacity",
    "stroke-linecap",
    "stroke-linejoin",
    "stroke-miterlimit",
    "stroke-dasharray",
    "stroke-dashoffset",
    "opacity",
    "stop-color",
    "stop-opacity",
    "clip-path",
    "clip-rule",
    "mask",
    "mask-type",
    "display",
    "visibility",
    "color",
    "font-family",
    "font-size",
    "font-weight",
    "font-style",
    "font-variant",
    "font-stretch",
    "text-anchor",
    "dominant-baseline",
    "alignment-baseline",
    "baseline-shift",
    "letter-spacing",
    "word-spacing",
    "text-decoration",
    "writing-mode",
    "direction",
    "unicode-bidi",
    "shape-rendering",
    "text-rendering",
    "color-interpolation",
    "paint-order",
    "vector-effect",
    "isolation",
    "mix-blend-mode",
    "overflow",
    "transform-origin",
];

/// CSS functions a value may call. url() is further limited to a local #id.
const FUNCTIONS: &[&str] = &[
    "url",
    "rgb",
    "rgba",
    "hsl",
    "hsla",
    "matrix",
    "translate",
    "translatex",
    "translatey",
    "scale",
    "scalex",
    "scaley",
    "rotate",
    "skewx",
    "skewy",
];

/// Validate `b`. Returns a [`Refusal`] for anything outside the allowlist.
pub fn check(b: &[u8]) -> Result<Checked, Refusal> {
    let mut res = Checked::default();
    // Caps before any parse.
    if b.len() > MAX_BYTES {
        return Err(refuse(code::TOO_LARGE, ""));
    }
    // Every element, comment, PI and directive starts with '<', so this is an
    // upper bound on the elements the parser will see.
    if b.iter().filter(|&&c| c == b'<').count() > MAX_ELEMENTS {
        return Err(refuse(code::TOO_MANY_ELEMENTS, ""));
    }
    let Ok(text) = std::str::from_utf8(b) else {
        return Err(refuse(code::ENCODING, ""));
    };
    if b.starts_with(&[0xEF, 0xBB, 0xBF]) {
        return Err(refuse(code::ENCODING, ""));
    }
    // Only UTF-8 may be declared.
    if let Some(decl) = text.strip_prefix("<?xml") {
        if let Some(end) = decl.find("?>") {
            let enc = proc_inst_param(&decl[..end], "encoding");
            if !enc.is_empty() && !enc.eq_ignore_ascii_case("utf-8") {
                return Err(refuse(code::ENCODING, &enc));
            }
        }
    }

    struct Frame {
        raw: RawName,
        name: (Ns, String),
        bound: Vec<String>,
        manifest: bool,
    }
    let mut stack: Vec<Frame> = Vec::new();
    let mut scope = Scope::new();
    let (mut seen_root, mut root_closed) = (false, false);
    let mut manifest = String::new();
    let mut elements_seen = 0usize;
    let mut ns_decls = 0usize;
    let mut lx = Lexer::new(text.as_bytes());
    loop {
        let off = lx.pos;
        let tok = match lx.raw_token() {
            Ok(Some(t)) => t,
            Ok(None) => break,
            Err(()) => return Err(refuse(code::PARSE, "")),
        };
        match tok {
            Token::ProcInst { target, inst } => {
                // Only the XML declaration, only at the very start, only UTF-8.
                if target != "xml" || off != 0 {
                    return Err(refuse(code::PROC_INST, &target));
                }
                // Anything else in the declaration is markup to an HTML
                // parser, which ends "<?" at the first ">".
                if !is_xml_decl(&b[..lx.pos]) {
                    return Err(refuse(code::PROC_INST, "xml declaration"));
                }
                let enc = proc_inst_param(&inst, "encoding");
                if !enc.is_empty() && !enc.eq_ignore_ascii_case("utf-8") {
                    return Err(refuse(code::ENCODING, &enc));
                }
            }
            Token::Directive => return Err(refuse(code::DOCTYPE, "")),
            // Inert as XML, but the HTML parser ends a comment at "<!-->" or
            // "<!--->", so markup hidden in one runs if the file is ever
            // inlined into HTML.
            Token::Comment => return Err(refuse(code::COMMENT, "")),
            Token::CharData(t) => {
                // CDATA is text only in XML and SVG foreign content; an HTML
                // parser elsewhere reads "<![CDATA[" as a bogus comment ending
                // at the first ">", so markup in it would run if inlined.
                if b[off..].starts_with(b"<![CDATA[") {
                    return Err(refuse(code::TEXT, "cdata"));
                }
                let Some(top) = stack.last() else {
                    if !t.trim_matches(ASCII_SPACE).is_empty() {
                        return Err(refuse(code::TEXT, "outside root"));
                    }
                    continue;
                };
                if top.manifest {
                    manifest.push_str(&t);
                    continue;
                }
                let text_allowed =
                    top.name.0.is(NS_SVG) && TEXT_ELEMENTS.contains(&top.name.1.as_str());
                if !text_allowed && !t.trim_matches(ASCII_SPACE).is_empty() {
                    return Err(refuse(code::TEXT, &top.name.1));
                }
            }
            Token::Start { name, attrs } => {
                elements_seen += 1;
                if elements_seen > MAX_ELEMENTS {
                    return Err(refuse(code::TOO_MANY_ELEMENTS, ""));
                }
                if stack.len() >= MAX_DEPTH {
                    return Err(refuse(code::TOO_DEEP, ""));
                }
                if root_closed {
                    return Err(refuse(code::ROOT, "second root"));
                }
                let parent = stack.last();
                let (bound, el, resolved) = resolve(&name, &attrs, &mut scope, &mut ns_decls)?;
                let mut is_manifest = false;
                match parent {
                    None => {
                        // Unprefixed, so an HTML parser also sees an svg
                        // element and parses its content as SVG.
                        if !el.0.is(NS_SVG) || el.1 != "svg" || !name.space.is_empty() {
                            return Err(refuse(code::ROOT, &el.1));
                        }
                        seen_root = true;
                    }
                    Some(p) if p.manifest => return Err(refuse(code::METADATA, &el.1)),
                    Some(p) if p.name.0.is(NS_SVG) && p.name.1 == "metadata" => {
                        // The only thing metadata may hold: one opaque C2PA
                        // manifest of base64 text, no elements, no attributes.
                        if !el.0.is(NS_C2PA) || el.1 != "manifest" || res.c2pa_present {
                            return Err(refuse(code::METADATA, &el.1));
                        }
                        is_manifest = true;
                    }
                    Some(_) => {}
                }
                // Every element but the C2PA manifest is unprefixed: an HTML
                // parser treats "s:rect" as an unknown HTML element.
                if !is_manifest
                    && (!el.0.is(NS_SVG)
                        || !ELEMENTS.contains(&el.1.as_str())
                        || !name.space.is_empty())
                {
                    return Err(refuse(code::ELEMENT, &el.1));
                }
                check_attrs(&el, &resolved, is_manifest)?;
                stack.push(Frame {
                    raw: name,
                    name: el,
                    bound,
                    manifest: is_manifest,
                });
            }
            Token::End(name) => {
                let top = match stack.pop() {
                    Some(top) if top.raw == name => top,
                    _ => return Err(refuse(code::PARSE, "end tag")),
                };
                scope.unbind(&top.bound);
                if top.manifest {
                    check_manifest(&manifest)?;
                    res.c2pa_present = true;
                }
                if stack.is_empty() {
                    root_closed = true;
                }
            }
        }
    }
    if !stack.is_empty() {
        return Err(refuse(code::PARSE, "unclosed"));
    }
    if !seen_root {
        return Err(refuse(code::ROOT, "none"));
    }
    Ok(res)
}

/// A namespace URI, interned: equal URIs share one id, so comparing or
/// hashing a resolved name never re-reads a long URI.
#[derive(Clone, Debug)]
struct Ns {
    id: usize,
    uri: Rc<str>,
}

impl Ns {
    fn is(&self, uri: &str) -> bool {
        &*self.uri == uri
    }
}

/// The in-scope namespace bindings: one table for the whole document, each
/// prefix mapped to a stack of bindings that an end tag pops. Work per
/// element is proportional to its own declarations, never to the bindings
/// already in scope.
struct Scope {
    bindings: HashMap<String, Vec<Ns>>,
    interned: HashMap<Rc<str>, usize>,
}

impl Scope {
    fn new() -> Self {
        let mut s = Scope {
            bindings: HashMap::new(),
            interned: HashMap::new(),
        };
        let xml = s.intern(NS_XML);
        s.bindings.insert("xml".to_string(), vec![xml]);
        s
    }

    fn intern(&mut self, uri: &str) -> Ns {
        if let Some((uri, &id)) = self.interned.get_key_value(uri) {
            return Ns {
                id,
                uri: uri.clone(),
            };
        }
        let id = self.interned.len();
        let uri: Rc<str> = Rc::from(uri);
        self.interned.insert(uri.clone(), id);
        Ns { id, uri }
    }

    fn bind(&mut self, prefix: &str, uri: &str) {
        let ns = self.intern(uri);
        self.bindings
            .entry(prefix.to_string())
            .or_default()
            .push(ns);
    }

    fn get(&self, prefix: &str) -> Option<&Ns> {
        self.bindings.get(prefix).and_then(|v| v.last())
    }

    fn unbind(&mut self, prefixes: &[String]) {
        for p in prefixes {
            if let Some(v) = self.bindings.get_mut(p) {
                v.pop();
            }
        }
    }
}

/// The unbound default namespace: no namespace.
const NO_NS: &str = "";

type Resolved<'a> = (Vec<String>, (Ns, String), Vec<(Ns, &'a str, &'a str)>);

/// Apply one start tag's namespace declarations to `scope` and resolve the
/// element and attribute names (Namespaces in XML 1.0). An unbound prefix, a
/// name with two colons, a duplicate attribute (raw or resolved) or a
/// reserved-prefix misuse is a parse error, as in a browser. Returns the
/// prefixes bound here, for the end tag to unbind.
fn resolve<'a>(
    t: &RawName,
    attrs: &'a [(RawName, String)],
    scope: &mut Scope,
    ns_decls: &mut usize,
) -> Result<Resolved<'a>, Refusal> {
    let bad = |d: &str| refuse(code::PARSE, d);
    let valid_name =
        |n: &RawName| !n.local.is_empty() && !n.local.contains(':') && !n.space.contains(':');
    if !valid_name(t) {
        return Err(bad("name"));
    }
    let mut bound = Vec::new();
    let mut raw_seen: HashSet<(&str, &str)> = HashSet::with_capacity(attrs.len());
    for (n, v) in attrs {
        if !valid_name(n) {
            return Err(bad("name"));
        }
        if !raw_seen.insert((&n.space, &n.local)) {
            return Err(bad(&format!("duplicate {}", n.local)));
        }
        if n.space.is_empty() && n.local == "xmlns" {
            if v == NS_XML || v == NS_XMLNS {
                return Err(bad("xmlns"));
            }
            scope.bind("", v);
            bound.push(String::new());
        } else if n.space == "xmlns" {
            if n.local == "xmlns"
                || v.is_empty()
                || (n.local == "xml") != (v == NS_XML)
                || v == NS_XMLNS
            {
                return Err(bad(&format!("xmlns:{}", n.local)));
            }
            *ns_decls += 1;
            if !PREFIX_NAMESPACES.contains(&v.as_str()) || *ns_decls > MAX_NAMESPACE_DECLS {
                return Err(refuse(code::NAMESPACE, &format!("xmlns:{}", n.local)));
            }
            scope.bind(&n.local, v);
            bound.push(n.local.clone());
        }
    }
    let el = if t.space.is_empty() {
        match scope.get("") {
            Some(ns) => ns.clone(),
            None => scope.intern(NO_NS),
        }
    } else {
        match scope.get(&t.space) {
            Some(ns) if t.space != "xmlns" => ns.clone(),
            _ => return Err(bad("unbound prefix")),
        }
    };
    let no_ns = scope.intern(NO_NS);
    let mut seen: HashSet<(usize, &str)> = HashSet::with_capacity(attrs.len());
    let mut out = Vec::with_capacity(attrs.len());
    for (n, v) in attrs {
        if (n.space.is_empty() && n.local == "xmlns") || n.space == "xmlns" {
            continue;
        }
        // Unprefixed attributes have no namespace.
        let ns = if n.space.is_empty() {
            no_ns.clone()
        } else {
            match scope.get(&n.space) {
                Some(ns) => ns.clone(),
                None => return Err(bad("unbound prefix")),
            }
        };
        if !seen.insert((ns.id, &n.local)) {
            return Err(bad(&format!("duplicate {}", n.local)));
        }
        out.push((ns, n.local.as_str(), v.as_str()));
    }
    Ok((bound, (el, t.local.clone()), out))
}

fn check_attrs(
    el: &(Ns, String),
    list: &[(Ns, &str, &str)],
    manifest: bool,
) -> Result<(), Refusal> {
    for &(ref ns, local, value) in list {
        let space: &str = &ns.uri;
        if value.len() > MAX_ATTR_BYTES {
            return Err(refuse(code::ATTRIBUTE_TOO_LARGE, local));
        }
        if manifest {
            return Err(refuse(code::METADATA, local));
        } else if space == NS_XML && local == "space" {
            if value != "default" && value != "preserve" {
                return Err(refuse(code::ATTRIBUTE, "xml:space"));
            }
        } else if local == "href" && (space.is_empty() || space == NS_XLINK) {
            let v = value.trim_matches(ASCII_SPACE);
            if go_lower(v).starts_with("data:") {
                return Err(refuse(code::DATA_URI, "href"));
            }
            if !is_local_id(v) {
                return Err(refuse(code::HREF, &el.1));
            }
            if !HREF_ELEMENTS.contains(&el.1.as_str()) {
                return Err(refuse(code::ATTRIBUTE, &format!("href on {}", el.1)));
            }
        } else if !space.is_empty() {
            return Err(refuse(code::ATTRIBUTE, &format!("{space}:{local}")));
        } else if local == "style" {
            check_style(value)?;
        } else if ATTRS.contains(&local) || PROPS.contains(&local) {
            check_value(local, value)?;
        } else {
            return Err(refuse(code::ATTRIBUTE, local));
        }
    }
    Ok(())
}

/// Check one attribute or CSS value. The tokenizer has already decoded
/// character references, so this sees what the renderer sees.
fn check_value(name: &str, v: &str) -> Result<(), Refusal> {
    let low = go_lower(v);
    if low.contains("data:") {
        return Err(refuse(code::DATA_URI, name));
    }
    // CSS escapes, comments, at-rules, block and declaration delimiters (in a
    // value they could only smuggle syntax).
    if v.contains(['\\', '@', '{', '}', '<', '>', ';']) || v.contains("/*") || v.contains("*/") {
        return Err(refuse(code::CSS, name));
    }
    for (start, func) in fn_calls(v) {
        let func = func.to_ascii_lowercase();
        if !FUNCTIONS.contains(&func.as_str()) {
            return Err(refuse(code::CSS, &format!("{name} {func}()")));
        }
        if func != "url" {
            continue;
        }
        // url( must be written exactly so and hold a local #id.
        match url_arg(&v[start..]) {
            Some(arg) if is_local_id(arg) => {}
            _ => return Err(refuse(code::URL, name)),
        }
    }
    if low.contains("javascript:") || low.contains("expression") {
        return Err(refuse(code::CSS, name));
    }
    Ok(())
}

/// Check a style attribute: a ;-separated list of allowed presentation
/// properties with checked values.
fn check_style(v: &str) -> Result<(), Refusal> {
    if v.contains(['\\', '@', '{', '}', '<', '>']) || v.contains("/*") {
        return Err(refuse(code::CSS, "style"));
    }
    for decl in v.split(';') {
        if decl.trim_matches(ASCII_SPACE).is_empty() {
            continue;
        }
        let (name, value, ok) = match decl.split_once(':') {
            Some((n, v)) => (n, v, true),
            None => (decl, "", false),
        };
        let name = go_lower(name.trim_matches(ASCII_SPACE));
        if !ok || !is_prop_name(&name) || !PROPS.contains(&name.as_str()) {
            return Err(refuse(code::CSS, &format!("style {name}")));
        }
        check_value(&format!("style {name}"), value.trim_matches(ASCII_SPACE))?;
    }
    Ok(())
}

/// The C2PA payload is opaque base64 text that must decode and start with a
/// JUMBF superbox ("jumb" at offset 4). Nothing renderable can be inside: the
/// element allows no children and no attributes.
fn check_manifest(s: &str) -> Result<(), Refusal> {
    let b64_char = |c: char| {
        c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=') || ASCII_SPACE.contains(&c)
    };
    if !s.chars().all(b64_char) {
        return Err(refuse(code::C2PA, "not base64"));
    }
    let joined: String = s.split(ASCII_SPACE).collect();
    // Go's base64.StdEncoding: padding required, non-zero trailing bits allowed.
    let engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::RequireCanonical)
            .with_decode_allow_trailing_bits(true),
    );
    match engine.decode(joined.as_bytes()) {
        Ok(raw) if raw.len() >= 8 && &raw[4..8] == b"jumb" => Ok(()),
        _ => Err(refuse(code::C2PA, "not a JUMBF box")),
    }
}

/// `^#[A-Za-z_][A-Za-z0-9_.-]{0,127}$`
fn is_local_id(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2
        && b.len() <= 129
        && b[0] == b'#'
        && (b[1].is_ascii_alphabetic() || b[1] == b'_')
        && b[2..]
            .iter()
            .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'-'))
}

/// `^-?[A-Za-z][A-Za-z-]*$`
fn is_prop_name(s: &str) -> bool {
    let b = s.strip_prefix('-').unwrap_or(s).as_bytes();
    !b.is_empty()
        && b[0].is_ascii_alphabetic()
        && b.iter().all(|&c| c.is_ascii_alphabetic() || c == b'-')
}

fn is_regex_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\x0c' | b'\r')
}

/// The matches of `([A-Za-z_-][A-Za-z0-9_-]*)?\s*\(` (leftmost-first, as Go's
/// FindAll): for each '(' the match start and the function name before it.
fn fn_calls(v: &str) -> Vec<(usize, &str)> {
    let b = v.as_bytes();
    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'-';
    let ident_start = |c: u8| c.is_ascii_alphabetic() || c == b'_' || c == b'-';
    let mut out = Vec::new();
    let mut pos = 0;
    while let Some(k) = b[pos..].iter().position(|&c| c == b'(').map(|i| i + pos) {
        let mut s = k;
        while s > pos && is_regex_space(b[s - 1]) {
            s -= 1;
        }
        let mut r = s;
        while r > pos && ident(b[r - 1]) {
            r -= 1;
        }
        match (r..s).find(|&i| ident_start(b[i])) {
            Some(p) => out.push((p, &v[p..s])),
            None => out.push((s, "")),
        }
        pos = k + 1;
    }
    out
}

/// `^(?i:url)\(\s*(?:"([^"]*)"|'([^']*)'|([^\s'")]*))\s*\)` on `s`; returns
/// the argument.
fn url_arg(s: &str) -> Option<&str> {
    let b = s.as_bytes();
    if b.len() < 4 || !b[..3].eq_ignore_ascii_case(b"url") || b[3] != b'(' {
        return None;
    }
    let mut i = 4;
    while i < b.len() && is_regex_space(b[i]) {
        i += 1;
    }
    let close = |mut j: usize| {
        while j < b.len() && is_regex_space(b[j]) {
            j += 1;
        }
        j < b.len() && b[j] == b')'
    };
    if i < b.len() && (b[i] == b'"' || b[i] == b'\'') {
        let q = b[i];
        let end = b[i + 1..].iter().position(|&c| c == q)? + i + 1;
        return close(end + 1).then(|| &s[i + 1..end]);
    }
    let mut j = i;
    while j < b.len() && !is_regex_space(b[j]) && !matches!(b[j], b'\'' | b'"' | b')') {
        j += 1;
    }
    close(j).then(|| &s[i..j])
}

/// The pseudo-attribute `name` of an XML declaration, as the Go validator's
/// `name\s*=\s*(?:"([^"]*)"|'([^']*)')` reads it (leftmost match).
fn proc_inst_param(inst: &str, name: &str) -> String {
    let b = inst.as_bytes();
    let mut from = 0;
    while let Some(i) = inst[from..].find(name).map(|i| i + from) {
        from = i + 1;
        let mut j = i + name.len();
        while j < b.len() && is_regex_space(b[j]) {
            j += 1;
        }
        if j >= b.len() || b[j] != b'=' {
            continue;
        }
        j += 1;
        while j < b.len() && is_regex_space(b[j]) {
            j += 1;
        }
        if j < b.len() && (b[j] == b'"' || b[j] == b'\'') {
            if let Some(end) = b[j + 1..].iter().position(|&c| c == b[j]) {
                return inst[j + 1..j + 1 + end].to_string();
            }
        }
    }
    String::new()
}

/// Lowercase as Go's strings.ToLower does for the ASCII substrings this
/// module looks for: the only non-ASCII code points that lowercase to ASCII
/// are KELVIN SIGN (k) and LATIN CAPITAL LETTER I WITH DOT ABOVE (i).
fn go_lower(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\u{212A}' => 'k',
            '\u{0130}' => 'i',
            c => c.to_ascii_lowercase(),
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Tokenizer: a port of Go's encoding/xml Decoder.RawToken in strict mode.

#[derive(Debug, Clone, PartialEq, Eq)]
struct RawName {
    space: String,
    local: String,
}

enum Token {
    ProcInst {
        target: String,
        inst: String,
    },
    Directive,
    Comment,
    CharData(String),
    Start {
        name: RawName,
        attrs: Vec<(RawName, String)>,
    },
    End(RawName),
}

/// Parse errors carry no detail: every one is `parse_error`.
type Lex<T> = Result<T, ()>;

struct Lexer<'a> {
    b: &'a [u8],
    pos: usize,
    need_close: Option<RawName>,
}

impl<'a> Lexer<'a> {
    fn new(b: &'a [u8]) -> Self {
        Lexer {
            b,
            pos: 0,
            need_close: None,
        }
    }

    fn getc(&mut self) -> Option<u8> {
        let c = *self.b.get(self.pos)?;
        self.pos += 1;
        Some(c)
    }

    fn mustgetc(&mut self) -> Lex<u8> {
        self.getc().ok_or(())
    }

    fn ungetc(&mut self) {
        self.pos -= 1;
    }

    fn space(&mut self) {
        while let Some(b' ' | b'\r' | b'\n' | b'\t') = self.b.get(self.pos) {
            self.pos += 1;
        }
    }

    /// Go's readName: a run of name bytes (any byte >= 0x80 counts). Returns
    /// None, consuming nothing, when the first byte cannot start one.
    fn read_name(&mut self) -> Lex<Option<&'a str>> {
        let start = self.pos;
        let c = self.mustgetc()?;
        if c < 0x80 && !is_name_byte(c) {
            self.ungetc();
            return Ok(None);
        }
        loop {
            let c = self.mustgetc()?;
            if c < 0x80 && !is_name_byte(c) {
                self.ungetc();
                break;
            }
        }
        // The input is valid UTF-8 and the run stops at an ASCII byte.
        Ok(Some(
            std::str::from_utf8(&self.b[start..self.pos]).map_err(|_| ())?,
        ))
    }

    /// Go's name(): readName plus the XML Name production (ASCII only here).
    fn name(&mut self) -> Lex<&'a str> {
        let s = self.read_name()?.ok_or(())?;
        if !is_ascii_xml_name(s) {
            return Err(());
        }
        Ok(s)
    }

    fn nsname(&mut self) -> Lex<RawName> {
        let s = self.name()?;
        if s.matches(':').count() > 1 {
            return Err(());
        }
        Ok(match s.split_once(':') {
            Some((space, local)) if !space.is_empty() && !local.is_empty() => RawName {
                space: space.to_string(),
                local: local.to_string(),
            },
            _ => RawName {
                space: String::new(),
                local: s.to_string(),
            },
        })
    }

    fn raw_token(&mut self) -> Lex<Option<Token>> {
        if let Some(name) = self.need_close.take() {
            return Ok(Some(Token::End(name)));
        }
        let Some(c) = self.getc() else {
            return Ok(None);
        };
        if c != b'<' {
            self.ungetc();
            return Ok(Some(Token::CharData(self.text(None, false)?)));
        }
        match self.mustgetc()? {
            b'/' => {
                let name = self.nsname()?;
                self.space();
                if self.mustgetc()? != b'>' {
                    return Err(());
                }
                Ok(Some(Token::End(name)))
            }
            b'?' => {
                let target = self.name()?.to_string();
                self.space();
                let start = self.pos;
                let mut b0 = 0u8;
                loop {
                    let c = self.mustgetc()?;
                    if b0 == b'?' && c == b'>' {
                        break;
                    }
                    b0 = c;
                }
                let inst = String::from_utf8_lossy(&self.b[start..self.pos - 2]).into_owned();
                if target == "xml" {
                    let ver = go_proc_inst("version", inst.as_bytes());
                    if !ver.is_empty() && ver != b"1.0" {
                        return Err(());
                    }
                    let enc = go_proc_inst("encoding", inst.as_bytes());
                    if !enc.is_empty() && !enc.eq_ignore_ascii_case(b"utf-8") {
                        return Err(());
                    }
                }
                Ok(Some(Token::ProcInst { target, inst }))
            }
            b'!' => match self.mustgetc()? {
                b'-' => {
                    if self.mustgetc()? != b'-' {
                        return Err(());
                    }
                    let (mut b0, mut b1) = (0u8, 0u8);
                    loop {
                        let c = self.mustgetc()?;
                        if b0 == b'-' && b1 == b'-' {
                            if c != b'>' {
                                return Err(());
                            }
                            break;
                        }
                        (b0, b1) = (b1, c);
                    }
                    Ok(Some(Token::Comment))
                }
                b'[' => {
                    for want in b"CDATA[" {
                        if self.mustgetc()? != *want {
                            return Err(());
                        }
                    }
                    Ok(Some(Token::CharData(self.text(None, true)?)))
                }
                _ => {
                    self.directive()?;
                    Ok(Some(Token::Directive))
                }
            },
            _ => {
                self.ungetc();
                let name = self.nsname()?;
                let mut attrs = Vec::new();
                loop {
                    self.space();
                    let c = self.mustgetc()?;
                    if c == b'/' {
                        if self.mustgetc()? != b'>' {
                            return Err(());
                        }
                        self.need_close = Some(name.clone());
                        break;
                    }
                    if c == b'>' {
                        break;
                    }
                    self.ungetc();
                    let a = self.nsname()?;
                    self.space();
                    if self.mustgetc()? != b'=' {
                        return Err(());
                    }
                    self.space();
                    let q = self.mustgetc()?;
                    if q != b'"' && q != b'\'' {
                        return Err(());
                    }
                    attrs.push((a, self.text(Some(q), false)?));
                }
                Ok(Some(Token::Start { name, attrs }))
            }
        }
    }

    /// The rest of a `<!...>` directive, with Go's quote, nesting and
    /// embedded-comment handling (the first byte after `<!` is consumed).
    fn directive(&mut self) -> Lex<()> {
        let mut inquote = 0u8;
        let mut depth = 0i32;
        loop {
            let mut c = self.mustgetc()?;
            if inquote == 0 && c == b'>' && depth == 0 {
                return Ok(());
            }
            loop {
                // HandleB
                if c == inquote {
                    inquote = 0;
                } else if inquote != 0 {
                } else if c == b'\'' || c == b'"' {
                    inquote = c;
                } else if c == b'>' {
                    depth -= 1;
                } else if c == b'<' {
                    let mut redo = None;
                    for want in b"!--" {
                        let n = self.mustgetc()?;
                        if n != *want {
                            redo = Some(n);
                            break;
                        }
                    }
                    if let Some(n) = redo {
                        depth += 1;
                        c = n;
                        continue;
                    }
                    let (mut b0, mut b1) = (0u8, 0u8);
                    loop {
                        let n = self.mustgetc()?;
                        if b0 == b'-' && b1 == b'-' && n == b'>' {
                            break;
                        }
                        (b0, b1) = (b1, n);
                    }
                }
                break;
            }
        }
    }

    /// Go's text(): character data up to '<' (quote None), up to the quote,
    /// or a CDATA section up to "]]>". Decodes the five predefined entities
    /// and character references, normalizes \r\n and \r to \n, and refuses
    /// characters outside the XML Char range.
    fn text(&mut self, quote: Option<u8>, cdata: bool) -> Lex<String> {
        let (mut b0, mut b1) = (0u8, 0u8);
        let mut buf: Vec<u8> = Vec::new();
        let mut trunc = 0;
        loop {
            let Some(c) = self.getc() else {
                if cdata {
                    return Err(());
                }
                break;
            };
            if quote.is_none() && b0 == b']' && b1 == b']' && c == b'>' {
                if cdata {
                    trunc = 2;
                    break;
                }
                return Err(());
            }
            if c == b'<' && !cdata {
                if quote.is_some() {
                    return Err(());
                }
                self.ungetc();
                break;
            }
            if Some(c) == quote {
                break;
            }
            if c == b'&' && !cdata {
                let ch = self.entity()?;
                let mut tmp = [0u8; 4];
                buf.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
                (b0, b1) = (0, 0);
                continue;
            }
            if c == b'\r' {
                buf.push(b'\n');
            } else if b1 == b'\r' && c == b'\n' {
                // \r\n: the \n was already written.
            } else {
                buf.push(c);
            }
            (b0, b1) = (b1, c);
        }
        buf.truncate(buf.len() - trunc);
        let s = String::from_utf8(buf).map_err(|_| ())?;
        if !s.chars().all(is_xml_char) {
            return Err(());
        }
        Ok(s)
    }

    /// After '&': a character reference or one of the five predefined
    /// entities, ending in ';'. Anything else is an error in strict mode.
    fn entity(&mut self) -> Lex<char> {
        let c = self.mustgetc()?;
        if c == b'#' {
            let mut c = self.mustgetc()?;
            let mut base = 10;
            if c == b'x' {
                base = 16;
                c = self.mustgetc()?;
            }
            let start = self.pos - 1;
            while c.is_ascii_digit() || (base == 16 && c.is_ascii_hexdigit()) {
                c = self.mustgetc()?;
            }
            if c != b';' {
                return Err(());
            }
            let digits = std::str::from_utf8(&self.b[start..self.pos - 1]).map_err(|_| ())?;
            let n = u64::from_str_radix(digits, base).map_err(|_| ())?;
            if n > 0x10FFFF {
                return Err(());
            }
            // Go's string(rune(n)) turns a surrogate into U+FFFD.
            return Ok(char::from_u32(n as u32).unwrap_or('\u{FFFD}'));
        }
        self.ungetc();
        let name = self.read_name()?.unwrap_or("");
        if self.mustgetc()? != b';' {
            return Err(());
        }
        match name {
            "lt" => Ok('<'),
            "gt" => Ok('>'),
            "amp" => Ok('&'),
            "apos" => Ok('\''),
            "quot" => Ok('"'),
            _ => Err(()),
        }
    }
}

/// The XML declaration exactly (XML 1.0 XMLDecl): `<?xml`, version 1.0,
/// then optional encoding, then optional standalone, then `?>`.
fn is_xml_decl(b: &[u8]) -> bool {
    fn space(b: &[u8], i: &mut usize) -> bool {
        let start = *i;
        while *i < b.len() && matches!(b[*i], b' ' | b'\t' | b'\r' | b'\n') {
            *i += 1;
        }
        *i > start
    }
    // S name S? = S? quoted value; on success `i` is past the closing quote.
    fn pseudo(b: &[u8], i: &mut usize, name: &[u8], ok: impl Fn(&[u8]) -> bool) -> bool {
        let mut j = *i;
        if !space(b, &mut j) || !b[j..].starts_with(name) {
            return false;
        }
        j += name.len();
        space(b, &mut j);
        if b.get(j) != Some(&b'=') {
            return false;
        }
        j += 1;
        space(b, &mut j);
        let Some(&q) = b.get(j).filter(|&&c| c == b'"' || c == b'\'') else {
            return false;
        };
        let Some(end) = b[j + 1..].iter().position(|&c| c == q) else {
            return false;
        };
        if !ok(&b[j + 1..j + 1 + end]) {
            return false;
        }
        *i = j + 2 + end;
        true
    }
    let enc_name = |v: &[u8]| {
        v.first().is_some_and(|c| c.is_ascii_alphabetic())
            && v.iter()
                .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
    };
    let mut i = 5;
    if !b.starts_with(b"<?xml") || !pseudo(b, &mut i, b"version", |v| v == b"1.0") {
        return false;
    }
    pseudo(b, &mut i, b"encoding", enc_name);
    pseudo(b, &mut i, b"standalone", |v| v == b"yes" || v == b"no");
    space(b, &mut i);
    &b[i..] == b"?>"
}

fn is_name_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'_' | b':' | b'.' | b'-')
}

/// The XML Name production restricted to ASCII.
fn is_ascii_xml_name(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && (b[0].is_ascii_alphabetic() || b[0] == b'_' || b[0] == b':')
        && b.iter().all(|&c| is_name_byte(c))
}

fn is_xml_char(c: char) -> bool {
    matches!(c as u32, 0x09 | 0x0A | 0x0D | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF)
}

/// Go encoding/xml's internal procInst: the value of `param="..."` or
/// `param='...'`, with no space around '='.
fn go_proc_inst<'s>(param: &str, s: &'s [u8]) -> &'s [u8] {
    let param = format!("{param}=");
    let p = param.as_bytes();
    let lenp = p.len();
    let mut i = 0;
    let mut sep = 0u8;
    while i < s.len() {
        let sub = &s[i..];
        let Some(k) = sub.windows(lenp).position(|w| w == p) else {
            return b"";
        };
        if lenp + k >= sub.len() {
            return b"";
        }
        i += lenp + k + 1;
        let c = sub[lenp + k];
        if c == b'\'' || c == b'"' {
            sep = c;
            break;
        }
    }
    if sep == 0 {
        return b"";
    }
    match s[i..].iter().position(|&c| c == sep) {
        Some(j) => &s[i..i + j],
        None => b"",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn corpus() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/svg")
    }

    struct Case {
        file: String,
        verdict: String,
        code: String,
        c2pa_present: Option<bool>,
    }

    fn load_corpus() -> Vec<Case> {
        let raw = std::fs::read(corpus().join("manifest.json")).unwrap();
        let m: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        // The manifest's limits are the Go validator's; they must be ours.
        let limits = &m["limits"];
        assert_eq!(limits["max_bytes"], MAX_BYTES);
        assert_eq!(limits["max_elements"], MAX_ELEMENTS);
        assert_eq!(limits["max_depth"], MAX_DEPTH);
        assert_eq!(limits["max_attr_bytes"], MAX_ATTR_BYTES);
        m["cases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| Case {
                file: c["file"].as_str().unwrap().to_string(),
                verdict: c["verdict"].as_str().unwrap().to_string(),
                code: c["code"].as_str().unwrap_or_default().to_string(),
                c2pa_present: c["c2pa_present"].as_bool(),
            })
            .collect()
    }

    /// Every fixture gets the verdict and code the manifest records, and
    /// every file in the directory is in the manifest.
    #[test]
    fn corpus_matches_manifest() {
        let cases = load_corpus();
        let mut failures = Vec::new();
        for c in &cases {
            let b = std::fs::read(corpus().join(&c.file)).unwrap();
            let got = check(&b);
            match (c.verdict.as_str(), &got) {
                ("pass", Ok(r)) if Some(r.c2pa_present) == c.c2pa_present => {}
                ("refuse", Err(r)) if r.code == c.code => {}
                _ => failures.push(format!(
                    "{}: got {got:?}, want {} {}",
                    c.file, c.verdict, c.code
                )),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
        let listed: Vec<&str> = cases.iter().map(|c| c.file.as_str()).collect();
        for entry in std::fs::read_dir(corpus()).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if name.ends_with(".svg") {
                assert!(
                    listed.contains(&name.as_str()),
                    "{name} is not in manifest.json"
                );
            }
        }
    }

    /// Every refusal code a hostile file can earn is exercised by the corpus
    /// (too_large is tested below instead).
    #[test]
    fn corpus_covers_codes() {
        let seen: Vec<String> = load_corpus().into_iter().map(|c| c.code).collect();
        for want in [
            code::TOO_MANY_ELEMENTS,
            code::TOO_DEEP,
            code::ENCODING,
            code::PARSE,
            code::DOCTYPE,
            code::PROC_INST,
            code::ROOT,
            code::ELEMENT,
            code::ATTRIBUTE,
            code::HREF,
            code::DATA_URI,
            code::URL,
            code::CSS,
            code::TEXT,
            code::METADATA,
            code::C2PA,
            code::COMMENT,
            code::NAMESPACE,
        ] {
            assert!(seen.iter().any(|c| c == want), "no fixture for {want}");
        }
    }

    fn code_of(b: &[u8]) -> &'static str {
        match check(b) {
            Ok(_) => "pass",
            Err(r) => r.code,
        }
    }

    const HEAD: &str = r#"<svg xmlns="http://www.w3.org/2000/svg">"#;

    /// The byte cap is checked before anything is parsed; a path over the
    /// attribute cap is refused, one just under it passes.
    #[test]
    fn size_caps() {
        assert_eq!(code_of(&vec![0xff; MAX_BYTES + 1]), code::TOO_LARGE);
        let big = format!(
            r#"{HEAD}<path d="{}"/></svg>"#,
            "M0 0".repeat((MAX_BYTES - 200) / 4)
        );
        assert!(big.len() <= MAX_BYTES);
        assert_eq!(code_of(big.as_bytes()), code::ATTRIBUTE_TOO_LARGE);
        let ok = format!(
            r#"{HEAD}<path d="{}"/></svg>"#,
            "M0 0".repeat((MAX_ATTR_BYTES - 4) / 4)
        );
        assert_eq!(code_of(ok.as_bytes()), "pass");
    }

    /// The element cap holds at the edge (exactly at the cap passes), and
    /// depth is checked before descent.
    #[test]
    fn element_and_depth_caps() {
        let at = format!("{HEAD}{}</svg>", "<g/>".repeat(MAX_ELEMENTS - 2));
        assert_eq!(code_of(at.as_bytes()), "pass");
        let deep = format!(
            "{HEAD}{}{}</svg>",
            "<g>".repeat(MAX_DEPTH - 1),
            "</g>".repeat(MAX_DEPTH - 1)
        );
        assert_eq!(code_of(deep.as_bytes()), "pass");
        let deeper = format!(
            "{HEAD}{}{}</svg>",
            "<g>".repeat(MAX_DEPTH),
            "</g>".repeat(MAX_DEPTH)
        );
        assert_eq!(code_of(deeper.as_bytes()), code::TOO_DEEP);
    }

    /// Inputs built to make namespace and duplicate bookkeeping super-linear
    /// (Reviewer on #11): they must finish fast and keep their verdicts.
    fn adversarial_inputs() -> Vec<(&'static str, String, &'static str)> {
        let budget = MAX_BYTES - 1024;
        let long_uri = format!("urn:{}", "u".repeat(budget / 2));
        // A: one element, as many distinct attributes as the byte cap allows.
        let mut a = String::from(HEAD.trim_end_matches('>'));
        let mut i = 0;
        while a.len() < budget {
            a.push_str(&format!(" a{i}=\"\""));
            i += 1;
        }
        a.push_str("/>");
        // B: a 2 MB namespace URI, then that prefix on every attribute.
        let mut b = format!(r#"<svg xmlns="{NS_SVG}" xmlns:p="{long_uri}""#);
        let mut i = 0;
        while b.len() < budget {
            b.push_str(&format!(" p:a{i}=\"\""));
            i += 1;
        }
        b.push_str("/>");
        // C: a 2 MB URI in scope, then children that each bind a prefix.
        let mut c = format!(r#"<svg xmlns="{NS_SVG}" xmlns:p="{long_uri}">"#);
        let mut n = 1;
        while c.len() < budget && n < MAX_ELEMENTS - 2 {
            c.push_str(r#"<g xmlns:q="u"/>"#);
            n += 1;
        }
        c.push_str("</svg>");
        // D: many prefixes in scope, then children that each bind one more.
        let mut d = format!(r#"<svg xmlns="{NS_SVG}""#);
        let mut i = 0;
        while d.len() < budget / 2 {
            d.push_str(&format!(r#" xmlns:p{i}="u""#));
            i += 1;
        }
        d.push('>');
        let mut n = 0;
        while d.len() < budget && n < MAX_ELEMENTS - 3 {
            d.push_str(r#"<g xmlns:q="u"/>"#);
            n += 1;
        }
        d.push_str("</svg>");
        vec![
            ("A distinct attributes", a, code::ATTRIBUTE),
            ("B long URI on every attribute", b, code::NAMESPACE),
            ("C long URI in scope, binding children", c, code::NAMESPACE),
            ("D many prefixes, binding children", d, code::NAMESPACE),
        ]
    }

    #[test]
    fn bookkeeping_stays_linear() {
        for (name, input, want) in adversarial_inputs() {
            assert!(input.len() <= MAX_BYTES, "{name}: {} bytes", input.len());
            let t = std::time::Instant::now();
            assert_eq!(code_of(input.as_bytes()), want, "{name}");
            // Generous: linear work here is well under a second even in a
            // debug build; the quadratic version took minutes or ran out of
            // memory.
            assert!(
                t.elapsed() < std::time::Duration::from_secs(20),
                "{name}: {:?}",
                t.elapsed()
            );
        }
    }

    #[test]
    fn refusal_detail_bounded() {
        let long = "a".repeat(5000);
        let r = check(format!("{HEAD}<{long}/></svg>").as_bytes()).unwrap_err();
        assert!(r.detail.len() <= 64);
    }

    /// Cases where the Go tokenizer's exact grammar decides the verdict.
    #[test]
    fn tokenizer_edges() {
        let wrap = |inner: &str| format!("{HEAD}{inner}</svg>");
        for (input, want) in [
            // Character references are decoded before the value checks.
            (wrap(r##"<rect fill="&#x75;rl(#a)"/>"##), "pass"),
            (wrap(r#"<rect fill="&#0;"/>"#), code::PARSE),
            (wrap(r#"<rect fill="&#X41;"/>"#), code::PARSE),
            (wrap(r#"<rect fill="&nbsp;"/>"#), code::PARSE),
            (wrap(r#"<rect fill="a<b"/>"#), code::PARSE),
            (wrap("<text>a]]>b</text>"), code::PARSE),
            (wrap("<text><![CDATA[a<b]]></text>"), code::TEXT),
            (wrap("<text>&amp;&lt;</text>"), "pass"),
            // Go needs no space between attributes.
            (wrap(r#"<rect x="1"y="2"/>"#), "pass"),
            (wrap("<rect x=1/>"), code::PARSE),
            (wrap("<!-- a -- b -->"), code::PARSE),
            (wrap("<!--->"), code::PARSE),
            (
                "<?xml version=\"1.1\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                code::PARSE,
            ),
            (
                "<?xml version = \"1.1\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                code::PROC_INST,
            ),
            (
                "<?xml version = '1.0'\tstandalone=\"no\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                "pass",
            ),
            (
                "<?xml version=\"1.0\" standalone=\"no\" encoding=\"utf-8\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                code::PROC_INST,
            ),
            (
                "<?xml version=\"1.0\"encoding=\"utf-8\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                code::PROC_INST,
            ),
            (
                " <?xml version=\"1.0\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                code::PROC_INST,
            ),
            (
                "<!DOCTYPE svg><svg xmlns=\"http://www.w3.org/2000/svg\"/>".into(),
                code::DOCTYPE,
            ),
            ("<!DOCTYPE svg <!-- x --> ><svg/>".into(), code::DOCTYPE),
            ("<!DOCTYPE svg".into(), code::PARSE),
            (wrap("<a:b:c/>"), code::PARSE),
            (wrap("<x:rect/>"), code::PARSE),
            (wrap("<\u{e9}/>"), code::PARSE),
            (
                "<svg xmlns=\"http://www.w3.org/2000/svg\"></g>".into(),
                code::PARSE,
            ),
            (
                "<svg xmlns=\"http://www.w3.org/2000/svg\">".into(),
                code::PARSE,
            ),
            ("".into(), code::ROOT),
            // Style: Go lowercases KELVIN SIGN to k, so this is "stroke".
            (wrap("<rect style=\"stro\u{212A}e:red\"/>"), "pass"),
            (wrap(r#"<rect style="FILL: red"/>"#), "pass"),
            (wrap(r#"<rect style="fill:url(#a)"/>"#), "pass"),
            (wrap(r#"<rect style="fill:url( '#a' )"/>"#), "pass"),
            (wrap(r#"<rect fill="url(#a) url(x)"/>"#), code::URL),
            (wrap(r#"<rect fill="9(1)"/>"#), code::CSS),
            (wrap(r#"<rect fill="expressİon"/>"#), code::CSS),
        ] {
            assert_eq!(code_of(input.as_bytes()), want, "{input}");
        }
    }

    #[test]
    fn helpers_match_go_regexes() {
        assert_eq!(fn_calls("rgb(1,2,3) a b (x)"), vec![(0, "rgb"), (13, "b")]);
        assert_eq!(fn_calls("9x1("), vec![(1, "x1")]);
        assert_eq!(fn_calls(", ("), vec![(1, "")]);
        assert_eq!(url_arg("url(#a)"), Some("#a"));
        assert_eq!(url_arg("URL( \"#a\" )"), Some("#a"));
        assert_eq!(url_arg("url (#a)"), None);
        assert_eq!(url_arg("url(\"#a)"), None);
        assert_eq!(url_arg("url()"), Some(""));
        assert_eq!(
            proc_inst_param(r#" version="1.0" encoding = 'latin1'"#, "encoding"),
            "latin1"
        );
        assert_eq!(
            proc_inst_param(r#" encoding=x encoding="a""#, "encoding"),
            "a"
        );
        assert_eq!(
            go_proc_inst("encoding", br#" encoding ="x" encoding="y""#),
            b"y"
        );
        assert!(is_local_id("#a"));
        assert!(!is_local_id("#1"));
        assert!(!is_local_id(&format!("#a{}", "b".repeat(128))));
    }
}
