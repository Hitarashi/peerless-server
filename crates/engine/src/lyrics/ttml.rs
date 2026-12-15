use std::{
    collections::{HashMap, HashSet},
    sync::OnceLock,
};

use regex::Regex;

const MAX_TTML_PARAGRAPHS: usize = 5_000;
const GROUP_AGENT_VOICE: u32 = 1_000;

pub fn looks_like_ttml(raw: &str) -> bool {
    static TTML_ROOT_RE: OnceLock<Regex> = OnceLock::new();
    let sample = raw.trim_start_matches('\u{FEFF}').trim_start();
    let end = clamp_char_boundary(sample, 4096);
    let re = TTML_ROOT_RE
        .get_or_init(|| Regex::new(r"(?i)<(?:[A-Za-z_][\w.-]*:)?tt(?:\s|>)").expect("valid regex"));
    re.is_match(&sample[..end])
}

pub fn format_lrc_timestamp(time_ms: i64) -> String {
    let safe_ms = time_ms.max(0);
    let total_secs = safe_ms / 1_000;
    let hundredths = (safe_ms % 1_000) / 10;
    format!(
        "{:02}:{:02}.{:02}",
        total_secs / 60,
        total_secs % 60,
        hundredths
    )
}

/// Converts a TTML document (including Apple / AMLL word-timed spans, `x-bg`, `x-translation`,
/// and `ttm:agent` singer labels) into Enhanced LRC (`eLRC`).
pub fn parse_to_enhanced_lrc(raw_ttml: &str) -> Option<String> {
    let normalized = normalize_ttml_document(raw_ttml);
    if normalized.is_empty() || has_doctype_or_entity(&normalized) {
        return None;
    }

    let root = parse_xml_root(&normalized)?;
    let mut paragraphs = Vec::new();
    collect_elements_by_local_name(&root, "p", &mut paragraphs);
    if paragraphs.is_empty() || paragraphs.len() > MAX_TTML_PARAGRAPHS {
        return None;
    }

    let mut voices = AgentVoices::from_document(&root);
    let mut lines: Vec<(i64, usize, String)> = Vec::new();

    for (idx, paragraph) in paragraphs.into_iter().enumerate() {
        let Some(begin_ms) = resolve_paragraph_start_ms(paragraph) else {
            continue;
        };
        let mut extras = ParagraphExtras::default();
        let raw_body = serialize_children(paragraph, Some(&mut extras));
        let body = strip_redundant_end_tags(&normalize_paragraph_body(&raw_body));
        let bg = strip_redundant_end_tags(extras.background.replace('\n', " ").trim());

        if body.trim().is_empty() && bg.is_empty() {
            continue;
        }

        let timestamp = format!("[{}]", format_lrc_timestamp(begin_ms));
        let voice_prefix = voices
            .voice_of(paragraph, &root)
            .map(|n| format!("v{n}:"))
            .unwrap_or_default();

        let mut entry = String::new();
        entry.push_str(&timestamp);
        entry.push_str(&voice_prefix);
        entry.push_str(&body);
        if !bg.is_empty() {
            entry.push_str("\n[bg:");
            entry.push_str(&bg);
            entry.push(']');
        }
        let tr = extras.translation.trim();
        if !tr.is_empty() {
            entry.push('\n');
            if body.trim().is_empty() {
                entry.push_str("[tr:");
                entry.push_str(tr);
                entry.push(']');
            } else {
                entry.push_str(&timestamp);
                entry.push_str(tr);
            }
        }
        lines.push((begin_ms, idx, entry));
    }

    if lines.is_empty() {
        return None;
    }

    lines.sort_by_key(|(begin_ms, idx, _)| (*begin_ms, *idx));
    let rendered = lines
        .into_iter()
        .map(|(_, _, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    (!rendered.trim().is_empty()).then_some(rendered)
}

fn clamp_char_boundary(s: &str, max_bytes: usize) -> usize {
    let mut end = max_bytes.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    end
}

fn has_doctype_or_entity(raw: &str) -> bool {
    static DOCTYPE_RE: OnceLock<Regex> = OnceLock::new();
    let re =
        DOCTYPE_RE.get_or_init(|| Regex::new(r"(?i)<!\s*(?:DOCTYPE|ENTITY)").expect("valid regex"));
    re.is_match(raw)
}

fn normalize_ttml_document(raw: &str) -> String {
    let stripped =
        raw.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{FEFF}' || is_format_char(c));
    if stripped
        .as_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"<?xml"))
        && let Some(end) = stripped.find("?>")
    {
        return stripped[end + 2..].trim_start().to_owned();
    }
    stripped.to_owned()
}

fn is_format_char(c: char) -> bool {
    matches!(c, '\u{200B}' | '\u{200C}' | '\u{200D}' | '\u{2060}')
}

#[derive(Debug, Clone)]
enum XmlNode {
    Element(XmlElement),
    Text(String),
}

#[derive(Debug, Clone)]
struct XmlElement {
    name: String,
    attrs: Vec<(String, String)>,
    children: Vec<XmlNode>,
}

impl XmlElement {
    fn local_name(&self) -> &str {
        self.name
            .rsplit_once(':')
            .map_or(self.name.as_str(), |(_, local)| local)
    }

    fn attr(&self, target: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(target))
            .map(|(_, v)| v.as_str())
            .or_else(|| {
                let target_local = target.rsplit_once(':').map_or(target, |(_, l)| l);
                self.attrs
                    .iter()
                    .find(|(k, _)| {
                        let k_local = k.rsplit_once(':').map_or(k.as_str(), |(_, l)| l);
                        k_local.eq_ignore_ascii_case(target_local)
                    })
                    .map(|(_, v)| v.as_str())
            })
    }
}

fn parse_xml_root(input: &str) -> Option<XmlElement> {
    let mut parser = XmlParser { input, pos: 0 };
    parser.parse_first_element()
}

struct XmlParser<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> XmlParser<'a> {
    fn remaining(&self) -> &'a str {
        &self.input[self.pos..]
    }

    fn skip_ws(&mut self) {
        while let Some(c) = self.remaining().chars().next() {
            if c.is_whitespace() {
                self.pos += c.len_utf8();
            } else {
                break;
            }
        }
    }

    fn skip_misc(&mut self) {
        loop {
            self.skip_ws();
            if self.remaining().starts_with("<!--")
                && let Some(end) = self.remaining().find("-->")
            {
                self.pos += end + 3;
                continue;
            }
            if self.remaining().starts_with("<?")
                && let Some(end) = self.remaining().find("?>")
            {
                self.pos += end + 2;
                continue;
            }
            break;
        }
    }

    fn parse_first_element(&mut self) -> Option<XmlElement> {
        self.skip_misc();
        if !self.remaining().starts_with('<') {
            return None;
        }
        self.parse_element()
    }

    fn parse_element(&mut self) -> Option<XmlElement> {
        if !self.remaining().starts_with('<')
            || self.remaining().starts_with("</")
            || self.remaining().starts_with("<!")
        {
            return None;
        }
        self.pos += 1; // '<'
        let name = self.read_name()?;
        let mut attrs = Vec::new();
        let mut self_closing = false;

        loop {
            self.skip_ws();
            let rem = self.remaining();
            if rem.is_empty() {
                return None;
            }
            if rem.starts_with("/>") {
                self.pos += 2;
                self_closing = true;
                break;
            }
            if rem.starts_with('>') {
                self.pos += 1;
                break;
            }
            let attr_name = self.read_name()?;
            self.skip_ws();
            let attr_val = if self.remaining().starts_with('=') {
                self.pos += 1;
                self.skip_ws();
                self.read_attr_value()?
            } else {
                String::new()
            };
            attrs.push((attr_name, attr_val));
        }

        let mut children = Vec::new();
        if !self_closing {
            loop {
                let rem = self.remaining();
                if rem.is_empty() {
                    break;
                }
                if rem.starts_with("</") {
                    self.pos += 2;
                    let _close_name = self.read_name();
                    if let Some(gt) = self.remaining().find('>') {
                        self.pos += gt + 1;
                    }
                    break;
                }
                if rem.starts_with("<!--") {
                    if let Some(end) = rem.find("-->") {
                        self.pos += end + 3;
                    } else {
                        break;
                    }
                    continue;
                }
                if rem.starts_with("<?") {
                    if let Some(end) = rem.find("?>") {
                        self.pos += end + 2;
                    } else {
                        break;
                    }
                    continue;
                }
                if let Some(after) = rem.strip_prefix("<![CDATA[") {
                    if let Some(end) = after.find("]]>") {
                        children.push(XmlNode::Text(after[..end].to_owned()));
                        self.pos += 9 + end + 3;
                    } else {
                        children.push(XmlNode::Text(after.to_owned()));
                        self.pos = self.input.len();
                    }
                    continue;
                }
                if rem.starts_with('<') {
                    if let Some(child) = self.parse_element() {
                        children.push(XmlNode::Element(child));
                    } else if let Some(gt) = rem.find('>') {
                        self.pos += gt + 1;
                    } else {
                        break;
                    }
                } else if let Some(next_lt) = rem.find('<') {
                    let raw_text = &rem[..next_lt];
                    self.pos += next_lt;
                    children.push(XmlNode::Text(unescape_xml(raw_text)));
                } else {
                    children.push(XmlNode::Text(unescape_xml(rem)));
                    self.pos = self.input.len();
                    break;
                }
            }
        }

        Some(XmlElement {
            name,
            attrs,
            children,
        })
    }

    fn read_name(&mut self) -> Option<String> {
        let rem = self.remaining();
        let mut len = 0usize;
        for c in rem.chars() {
            if c.is_whitespace() || matches!(c, '=' | '>' | '/' | '<') {
                break;
            }
            len += c.len_utf8();
        }
        if len == 0 {
            return None;
        }
        let name = rem[..len].to_owned();
        self.pos += len;
        Some(name)
    }

    fn read_attr_value(&mut self) -> Option<String> {
        let rem = self.remaining();
        let quote = rem.chars().next()?;
        if quote != '"' && quote != '\'' {
            let len = rem
                .find(|c: char| c.is_whitespace() || c == '>' || c == '/')
                .unwrap_or(rem.len());
            let val = unescape_xml(&rem[..len]);
            self.pos += len;
            return Some(val);
        }
        self.pos += 1;
        let after = self.remaining();
        let end = after.find(quote)?;
        let val = unescape_xml(&after[..end]);
        self.pos += end + 1;
        Some(val)
    }
}

fn unescape_xml(input: &str) -> String {
    if !input.contains('&') {
        return input.to_owned();
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        if let Some(semi) = after.find(';')
            && semi <= 12
        {
            let entity = &after[..semi];
            let replacement = match entity {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    u32::from_str_radix(&entity[2..], 16)
                        .ok()
                        .and_then(char::from_u32)
                }
                _ if entity.starts_with('#') => {
                    entity[1..].parse::<u32>().ok().and_then(char::from_u32)
                }
                _ => None,
            };
            if let Some(ch) = replacement {
                out.push(ch);
                rest = &after[semi + 1..];
                continue;
            }
        }
        out.push('&');
        rest = after;
    }
    out.push_str(rest);
    out
}

fn collect_elements_by_local_name<'a>(
    elem: &'a XmlElement,
    local: &str,
    out: &mut Vec<&'a XmlElement>,
) {
    if elem.local_name().eq_ignore_ascii_case(local) {
        out.push(elem);
    }
    for child in &elem.children {
        if let XmlNode::Element(child_elem) = child {
            collect_elements_by_local_name(child_elem, local, out);
        }
    }
}

#[derive(Default)]
struct ParagraphExtras {
    background: String,
    translation: String,
}

impl ParagraphExtras {
    fn append_bg(&mut self, segment: &str) {
        if segment.trim().is_empty() {
            return;
        }
        if !self.background.is_empty() {
            self.background.push(' ');
        }
        self.background.push_str(segment);
    }

    fn append_tr(&mut self, segment: &str) {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            return;
        }
        if !self.translation.is_empty() {
            self.translation.push(' ');
        }
        self.translation.push_str(trimmed);
    }
}

struct AgentVoices {
    group_agent_ids: HashSet<String>,
    numbered_voices: HashSet<u32>,
    ordinals: HashMap<String, u32>,
    next_ordinal: u32,
}

impl AgentVoices {
    fn from_document(root: &XmlElement) -> Self {
        let mut group_agent_ids = HashSet::new();
        let mut agents = Vec::new();
        collect_elements_by_local_name(root, "agent", &mut agents);
        for agent in agents {
            if agent
                .attr("type")
                .is_some_and(|t| t.eq_ignore_ascii_case("group"))
                && let Some(id) = agent.attr("xml:id").or_else(|| agent.attr("id"))
                && !id.is_empty()
            {
                group_agent_ids.insert(id.to_owned());
            }
        }

        let mut numbered_voices = HashSet::new();
        numbered_voices.insert(GROUP_AGENT_VOICE);
        let mut all_elements = Vec::new();
        collect_all_elements(root, &mut all_elements);
        for elem in all_elements {
            if let Some(agent_id) = agent_id_of(elem)
                && let Some(num) = numbered_voice_of(agent_id)
            {
                numbered_voices.insert(num);
            }
        }

        Self {
            group_agent_ids,
            numbered_voices,
            ordinals: HashMap::new(),
            next_ordinal: 1,
        }
    }

    fn voice_of(&mut self, paragraph: &XmlElement, root: &XmlElement) -> Option<u32> {
        let agent_id = agent_id_of(paragraph).or_else(|| parent_agent_of(root, paragraph))?;
        if let Some(num) = numbered_voice_of(agent_id) {
            return Some(num);
        }
        if self.group_agent_ids.contains(agent_id) {
            return Some(GROUP_AGENT_VOICE);
        }
        if let Some(&existing) = self.ordinals.get(agent_id) {
            return Some(existing);
        }
        while self.numbered_voices.contains(&self.next_ordinal) {
            self.next_ordinal += 1;
        }
        let assigned = self.next_ordinal;
        self.next_ordinal += 1;
        self.ordinals.insert(agent_id.to_owned(), assigned);
        Some(assigned)
    }
}

fn collect_all_elements<'a>(elem: &'a XmlElement, out: &mut Vec<&'a XmlElement>) {
    out.push(elem);
    for child in &elem.children {
        if let XmlNode::Element(child_elem) = child {
            collect_all_elements(child_elem, out);
        }
    }
}

fn parent_agent_of(node: &XmlElement, target: *const XmlElement) -> Option<&str> {
    for child in &node.children {
        if let XmlNode::Element(child_elem) = child {
            if std::ptr::eq(child_elem, target) {
                return agent_id_of(node);
            }
            if let Some(found) = parent_agent_of(child_elem, target) {
                return Some(found);
            }
        }
    }
    None
}

fn agent_id_of(elem: &XmlElement) -> Option<&str> {
    elem.attr("ttm:agent")
        .or_else(|| elem.attr("agent"))
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn numbered_voice_of(agent_id: &str) -> Option<u32> {
    let rest = agent_id
        .strip_prefix('v')
        .or_else(|| agent_id.strip_prefix('V'))?;
    if rest.is_empty() || rest.len() > 4 || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

fn resolve_paragraph_start_ms(paragraph: &XmlElement) -> Option<i64> {
    if let Some(begin) = paragraph.attr("begin").and_then(parse_time_expression) {
        return Some(begin);
    }
    let mut spans = Vec::new();
    collect_elements_by_local_name(paragraph, "span", &mut spans);
    for span in spans {
        if let Some(begin) = span.attr("begin").and_then(parse_time_expression) {
            return Some(begin);
        }
    }
    None
}

fn serialize_children(elem: &XmlElement, mut extras: Option<&mut ParagraphExtras>) -> String {
    let mut out = String::new();
    for child in &elem.children {
        match child {
            XmlNode::Text(text) => out.push_str(&sanitize_text_fragment(text)),
            XmlNode::Element(child_elem) => {
                out.push_str(&serialize_element(child_elem, extras.as_deref_mut()));
            }
        }
    }
    out
}

fn serialize_element(elem: &XmlElement, extras: Option<&mut ParagraphExtras>) -> String {
    match elem.local_name().to_ascii_lowercase().as_str() {
        "br" => "\n".to_owned(),
        "span" => match role_of(elem).as_str() {
            "x-bg" => {
                if let Some(extra) = extras {
                    let bg = serialize_timed_span(elem, None);
                    extra.append_bg(&bg);
                }
                String::new()
            }
            "x-translation" => {
                if let Some(extra) = extras {
                    let tr = sanitize_text_fragment(&collect_text_content(elem));
                    extra.append_tr(&tr);
                }
                String::new()
            }
            "x-roman" => String::new(),
            _ => serialize_timed_span(elem, extras),
        },
        _ => serialize_children(elem, extras),
    }
}

fn collect_text_content(elem: &XmlElement) -> String {
    let mut out = String::new();
    for child in &elem.children {
        match child {
            XmlNode::Text(t) => out.push_str(t),
            XmlNode::Element(el) => out.push_str(&collect_text_content(el)),
        }
    }
    out
}

fn role_of(elem: &XmlElement) -> String {
    elem.attr("ttm:role")
        .or_else(|| elem.attr("role"))
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

fn serialize_timed_span(elem: &XmlElement, extras: Option<&mut ParagraphExtras>) -> String {
    let content = normalize_inline_text(&serialize_children(elem, extras));
    if content.trim().is_empty() {
        return String::new();
    }
    let Some(begin_ms) = elem.attr("begin").and_then(parse_time_expression) else {
        return content;
    };
    let end_tag = elem
        .attr("end")
        .and_then(parse_time_expression)
        .filter(|&end_ms| end_ms > begin_ms)
        .map(|end_ms| format!("<{}>", format_lrc_timestamp(end_ms)))
        .unwrap_or_default();
    format!("<{}>{}{}", format_lrc_timestamp(begin_ms), content, end_tag)
}

fn sanitize_text_fragment(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let cleaned: String = raw
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .chars()
        .filter(|&c| !is_format_char(c) && (!c.is_control() || c == '\n' || c == '\t'))
        .collect();
    if cleaned.is_empty() {
        return String::new();
    }
    if cleaned.chars().all(char::is_whitespace) {
        return if cleaned.contains('\n') || cleaned.contains('\t') {
            String::new()
        } else {
            " ".to_owned()
        };
    }
    collapse_whitespace(&cleaned)
}

fn collapse_whitespace(input: &str) -> String {
    static WS_RE: OnceLock<Regex> = OnceLock::new();
    let re = WS_RE.get_or_init(|| Regex::new(r"\s+").expect("valid regex"));
    re.replace_all(input, " ").into_owned()
}

fn normalize_inline_text(value: &str) -> String {
    static MULTI_SPACE_RE: OnceLock<Regex> = OnceLock::new();
    static NL_SPACE_RE: OnceLock<Regex> = OnceLock::new();
    let multi = MULTI_SPACE_RE.get_or_init(|| Regex::new(r" {2,}").expect("valid regex"));
    let nl = NL_SPACE_RE.get_or_init(|| Regex::new(r" *\n *").expect("valid regex"));
    let step1 = multi.replace_all(value, " ");
    let step2 = nl.replace_all(&step1, "\n");
    step2.trim_matches('\n').to_owned()
}

fn normalize_paragraph_body(value: &str) -> String {
    static MULTI_SPACE_RE: OnceLock<Regex> = OnceLock::new();
    let multi = MULTI_SPACE_RE.get_or_init(|| Regex::new(r" {2,}").expect("valid regex"));
    value
        .lines()
        .map(|line| multi.replace_all(line, " ").trim().to_owned())
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_owned()
}

/// Removes closing tag `<mm:ss.cc>` when immediately followed by optional whitespace and identical
/// opening tag `<mm:ss.cc>` (e.g. `I<00:09.44> <00:09.44>bet` -> `I <00:09.44>bet`).
fn strip_redundant_end_tags(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    let bytes = input.as_bytes();
    while i < bytes.len() {
        if bytes[i] == b'<'
            && i + 10 <= bytes.len()
            && is_lrc_ts_inside(&bytes[i + 1..i + 9])
            && bytes[i + 9] == b'>'
        {
            let tag = &bytes[i..i + 10];
            let mut j = i + 10;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j + 10 <= bytes.len() && &bytes[j..j + 10] == tag {
                out.push_str(&input[i + 10..j]);
                i = j;
                continue;
            }
        }
        let ch = input[i..].chars().next().expect("valid char");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_lrc_ts_inside(slice: &[u8]) -> bool {
    slice.len() == 8
        && slice[0].is_ascii_digit()
        && slice[1].is_ascii_digit()
        && slice[2] == b':'
        && slice[3].is_ascii_digit()
        && slice[4].is_ascii_digit()
        && slice[5] == b'.'
        && slice[6].is_ascii_digit()
        && slice[7].is_ascii_digit()
}

pub fn parse_time_expression(value: &str) -> Option<i64> {
    let normalized = value.trim();
    if normalized.is_empty() {
        return None;
    }
    if let Some(secs_str) = normalized
        .strip_suffix('s')
        .or_else(|| normalized.strip_suffix('S'))
    {
        let secs = secs_str.parse::<f64>().ok()?;
        return secs.is_finite().then(|| (secs * 1000.0).round() as i64);
    }
    if let Ok(secs) = normalized.parse::<f64>()
        && secs.is_finite()
    {
        return Some((secs * 1000.0).round() as i64);
    }

    let parts: Vec<&str> = normalized.split(':').collect();
    match parts.as_slice() {
        [min_s, sec_s] => {
            let mins = min_s.parse::<i64>().ok()?;
            let (secs, millis) = parse_seconds_with_fraction(sec_s)?;
            Some(mins * 60_000 + secs * 1_000 + millis)
        }
        [hr_s, min_s, sec_s] => {
            let hrs = hr_s.parse::<i64>().ok()?;
            let mins = min_s.parse::<i64>().ok()?;
            let (secs, millis) = parse_seconds_with_fraction(sec_s)?;
            Some(hrs * 3_600_000 + mins * 60_000 + secs * 1_000 + millis)
        }
        _ => None,
    }
}

fn parse_seconds_with_fraction(value: &str) -> Option<(i64, i64)> {
    let (sec_str, frac_str) = value.split_once('.').unwrap_or((value, ""));
    let secs = sec_str.parse::<i64>().ok()?;
    if frac_str.is_empty() {
        return Some((secs, 0));
    }
    let mut digits: String = frac_str.chars().take(3).collect();
    while digits.len() < 3 {
        digits.push('0');
    }
    let millis = digits.parse::<i64>().ok()?;
    Some((secs, millis))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_word_timed_ttml_with_bg_and_translation() {
        let ttml = r#"<?xml version="1.0" encoding="utf-8"?>
<tt xmlns="http://www.w3.org/ns/ttml" xmlns:ttm="http://www.w3.org/ns/ttml#metadata" xmlns:itunes="http://music.apple.com/lyric-ttml-internal" itunes:timing="Word">
  <head>
    <metadata>
      <ttm:agent type="person" xml:id="v1"/>
      <ttm:agent type="group" xml:id="group"/>
    </metadata>
  </head>
  <body>
    <div>
      <p begin="00:09.100" end="00:12.000" ttm:agent="v1">
        <span begin="00:09.100" end="00:09.440">I</span> <span begin="00:09.440" end="00:10.000">bet</span>
        <span ttm:role="x-bg">
          <span begin="00:10.200" end="00:10.900">(yeah)</span>
        </span>
        <span ttm:role="x-translation">Translation line</span>
      </p>
      <p begin="00:15.000" ttm:agent="group">Together now</p>
    </div>
  </body>
</tt>"#;

        let lrc = parse_to_enhanced_lrc(ttml).expect("parsed TTML");
        assert_eq!(
            lrc,
            "[00:09.10]v1:<00:09.10>I <00:09.44>bet<00:10.00>\n[bg:<00:10.20>(yeah)<00:10.90>]\n[00:09.10]Translation line\n[00:15.00]v1000:Together now"
        );
    }

    #[test]
    fn rejects_doctype_and_non_ttml() {
        assert!(!looks_like_ttml("[00:10.00]Just LRC"));
        assert!(looks_like_ttml(
            "<tt xmlns=\"http://www.w3.org/ns/ttml\"></tt>"
        ));
        assert_eq!(
            parse_to_enhanced_lrc(
                "<!DOCTYPE foo><tt><body><p begin=\"00:01.00\">hi</p></body></tt>"
            ),
            None
        );
    }

    #[test]
    fn handles_multibyte_tamil_utf8_around_word_tags_without_panicking() {
        let ttml = r#"<tt xmlns="http://www.w3.org/ns/ttml">
  <body><div>
    <p begin="00:01.000" end="00:05.000">
      <span begin="00:01.000" end="00:02.000">வாத்தி</span>
      <span begin="00:02.500" end="00:03.500">கபடி</span>
    </p>
  </div></body>
</tt>"#;
        let lrc = parse_to_enhanced_lrc(ttml).expect("parsed Tamil TTML");
        assert!(lrc.contains("வாத்தி"));
        assert!(lrc.contains("கபடி"));

        // Direct boundary regression: byte j+10 lands inside 'ி' (bytes 19..22).
        let stripped = strip_redundant_end_tags("<00:01.00>கதிர்");
        assert_eq!(stripped, "<00:01.00>கதிர்");
    }
}
