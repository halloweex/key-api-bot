//! К3 step 1 (the plan, revision 4): the UTM parse — one order comment in,
//! one verdict out — as `core/utm_classify.py` decides it:
//! [`parse`] is `parse_utm_from_comment`, [`classify`] is
//! `classify_traffic`, and [`columns`] is `utm_columns`, the row
//! `silver.order_utm` stores for the comment (`VERDICT_COLUMNS`).
//!
//! Python decides it with four regular expressions, and the `regex` crate
//! can say none of them as `re` reads them: three need a lookahead it does
//! not have, and its `\w`, `\s`, `\b` and `(?i)` are Unicode's, where `re`'s
//! are CPython's own — `\w` is `str.isalnum()` or `_` (`½` is a word
//! character, a combining accent is not), `\s` takes U+001C..U+001F, and
//! `(?i:i)` takes `İ` and `ı`. So each pattern is matched here by hand, as
//! `_sre` walks it: the same alternatives in the same order, greedy and lazy
//! repeats given back one character at a time, a search tried at every
//! position, `findall` resuming where its last match ended. Where the walk
//! cannot change the answer — `\w+:` gives back nothing that a `:` could
//! follow, and `\s` and `\w` share no character (the contract asserts it) —
//! it is not walked, and the comment at each site says why. The characters
//! each class takes are the interpreter's, from `contract/py.json`, through
//! [`crate::py`]: [`py::is_word`], [`py::isspace`],
//! [`py::matches_ignoring_case`], [`py::lower`], [`py::isdigit`] and
//! [`py::strip`].
//!
//! A comment is text Postgres holds, so it is valid UTF-8 with no NUL and no
//! surrogate: a Rust `&str` holds every comment Python is ever handed. Python
//! indexes a `str` by code point, and so does every walk here (`&[char]`).
//!
//! `contract/utm.json` (`tests/rust_k3_utm_contract.py`) holds this to the
//! app: the golden's comments, every edge the patterns turn on and a seeded
//! draw, each with what Python parsed and the row it wrote. Nothing here
//! reads or writes a table; the parse's Postgres half — what to parse, the
//! upsert, the verdict log — is the next step's.

use std::collections::HashSet;
use std::ops::Range;

use crate::py;

/// `core.utm_classify.RULE_VERSION`: the rules this copy decides by. The
/// verdict log (`app.order_channel_verdicts`) writes it beside each verdict.
pub const RULE_VERSION: &str = "r3";

/// `core.utm_classify.UTM_VERDICT_COLUMNS`: what [`columns`] returns, in its
/// order.
pub const VERDICT_COLUMNS: [&str; 12] = [
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_content",
    "utm_term",
    "utm_lang",
    "fbp",
    "fbc",
    "ttp",
    "fbclid",
    "traffic_type",
    "platform",
];

/// What `parse_utm_from_comment` returns: its dict, in insertion order. A
/// key is there at most once, and every value is non-empty.
pub type Parsed = Vec<(String, String)>;

/// The row [`columns`] makes of a comment: `VERDICT_COLUMNS`, None where
/// Python writes NULL.
pub type Row = [Option<String>; 12];

/// One match of a two-group pattern, as `findall` returns it: the key's
/// group and the value's. Every pattern here ends with its value, so the
/// match ends where the value does.
struct Match {
    key: Range<usize>,
    value: Range<usize>,
}

/// `parse_utm_from_comment(comment)`.
pub fn parse(comment: &str) -> Parsed {
    let mut parsed = Parsed::new();
    if comment.is_empty() {
        return parsed;
    }
    let text: Vec<char> = comment.chars().collect();
    // 1) The "UTM:" block, stripped, and its `key: value` pairs.
    if let Some(block) = utm_block(&text) {
        let block: String = text[block].iter().collect();
        let block: Vec<char> = py::strip(&block).chars().collect();
        for found in find_all(&block, block_pair_at) {
            take(&mut parsed, &block[found.key], &block[found.value]);
        }
    }
    // 2) Query-string pairs anywhere in the comment.
    for found in find_all(&text, query_pair_at) {
        take(&mut parsed, &text[found.key], &text[found.value]);
    }
    // 3) Bare tracking pairs, only when nothing above was taken.
    if parsed.is_empty() {
        for found in find_all(&text, bare_pair_at) {
            take(&mut parsed, &text[found.key], &text[found.value]);
        }
    }
    parsed
}

/// `take(key, value)`: the key stripped, lowercased and read through
/// `_KEY_ALIASES`; the value stripped, then its trailing dots and commas
/// (only those: `"x ."` keeps its space); the first non-empty value of a key
/// wins.
fn take(parsed: &mut Parsed, key: &[char], value: &[char]) {
    let key: String = key.iter().collect();
    let key = py::lower(py::strip(&key));
    let key = match key.as_str() {
        "fbp" => "_fbp".to_owned(),
        "fbc" => "_fbc".to_owned(),
        _ => key,
    };
    let value: String = value.iter().collect();
    let value = py::strip(&value).trim_end_matches(['.', ',']);
    if !value.is_empty() && !parsed.iter().any(|(taken, _)| *taken == key) {
        parsed.push((key, value.to_owned()));
    }
}

/// `pattern.findall(text)` for a pattern of two groups that never matches
/// empty: a search from each position in turn, the next one from where the
/// last match ended.
fn find_all(text: &[char], match_at: fn(&[char], usize) -> Option<Match>) -> Vec<Match> {
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(next) = (from..text.len()).find_map(|at| match_at(text, at)) {
        from = next.value.end;
        found.push(next);
    }
    found
}

// ─── 1) the block: r'(?i:UTM):\s*(.+?)(?:\n\s*\n|\n(?!(?i:utm_|_fb|ttp|fbclid|fbp|fbc))[A-ZА-ЯІЇЄ]|$)', DOTALL

/// `re.search(...)` of the block's pattern: group 1's span, or None.
fn utm_block(s: &[char]) -> Option<Range<usize>> {
    let n = s.len();
    (0..n.saturating_sub(3)).find_map(|at| {
        let prefix = literal_at(s, at, "utm") && s[at + 3] == ':';
        if !prefix {
            return None;
        }
        let after = at + 4;
        let spaces = space_run(s, after);
        // `(.+?)` needs a character. After the greedy `\s*` there is one,
        // unless the spaces ran to the end: then `\s*` gives its last one
        // back, and with none to give the search moves on.
        let first = if spaces < n {
            spaces
        } else if spaces > after {
            spaces - 1
        } else {
            return None;
        };
        // The shortest group a terminator follows. `$` follows the last
        // character, so there is always one.
        (first + 1..=n)
            .find(|&end| block_ends_at(s, end))
            .map(|end| first..end)
    })
}

/// Whether the block's terminator matches at `at`, any of its three
/// alternatives.
fn block_ends_at(s: &[char], at: usize) -> bool {
    let n = s.len();
    if at < n && s[at] == '\n' {
        // `\n\s*\n`: `\s*` takes the newline it needs, or gives back to it,
        // so a second newline among the spaces after the first is enough.
        if s[at + 1..]
            .iter()
            .take_while(|c| py::isspace(**c))
            .any(|c| *c == '\n')
        {
            return true;
        }
        // `\n(?!(?i:utm_|_fb|ttp|fbclid|fbp|fbc))[A-ZА-ЯІЇЄ]`.
        if at + 1 < n && !names_a_tracking_key(s, at + 1) && opens_a_section(s[at + 1]) {
            return true;
        }
    }
    // `$` without MULTILINE: the end, or before a newline that ends the text.
    at == n || (at + 1 == n && s[at] == '\n')
}

/// The lookahead's `(?i:utm_|_fb|ttp|fbclid|fbp|fbc)` at `at`.
fn names_a_tracking_key(s: &[char], at: usize) -> bool {
    ["utm_", "_fb", "ttp", "fbclid", "fbp", "fbc"]
        .iter()
        .any(|key| literal_at(s, at, key))
}

/// The class `[A-ZА-ЯІЇЄ]`, case-sensitive: the block's pattern scopes
/// `(?i:…)` to its two groups, so a lowercase letter never ends it.
fn opens_a_section(c: char) -> bool {
    matches!(c, 'A'..='Z' | 'А'..='Я' | 'І' | 'Ї' | 'Є')
}

/// Whether `s` holds `letters` at `at`, each letter matched as `(?i:…)`
/// matches it.
fn literal_at(s: &[char], at: usize, letters: &str) -> bool {
    let mut at = at;
    for letter in letters.chars() {
        match s.get(at) {
            Some(&c) if py::matches_ignoring_case(letter, c) => at += 1,
            _ => return false,
        }
    }
    true
}

// ─── the pairs: r'(\w+):\s*((?:(?!,\s*\w+:)[^;\n\r])+)' over the block ───────

/// The block's pair pattern at `at`. `(\w+)` takes the longest run of word
/// characters, and giving any back leaves a word character where the `:`
/// must be, so only the whole run can be the key.
fn block_pair_at(s: &[char], at: usize) -> Option<Match> {
    let key_end = word_run(s, at);
    if key_end == at || s.get(key_end) != Some(&':') {
        return None;
    }
    value_after(s, at..key_end, key_end + 1)
}

/// `\s*((?:(?!,\s*\w+:)[^;\n\r])+)` from `from`, the key's match around it.
/// `\s*` is greedy and gives back one character at a time until the value
/// can take its first; the value then takes all it can.
fn value_after(s: &[char], key: Range<usize>, from: usize) -> Option<Match> {
    let spaces = space_run(s, from);
    let start = (from..=spaces).rev().find(|&at| value_takes(s, at))?;
    let mut end = start + 1;
    while value_takes(s, end) {
        end += 1;
    }
    Some(Match {
        key,
        value: start..end,
    })
}

/// `(?!,\s*\w+:)[^;\n\r]` at `at`.
fn value_takes(s: &[char], at: usize) -> bool {
    at < s.len() && !matches!(s[at], ';' | '\n' | '\r') && !comma_before_a_key(s, at)
}

/// `,\s*\w+:` at `at`. The spaces and the word cannot share a character, so
/// `\s*` must take all of its run and `\w+` all of its own.
fn comma_before_a_key(s: &[char], at: usize) -> bool {
    if s.get(at) != Some(&',') {
        return false;
    }
    let key = space_run(s, at + 1);
    let end = word_run(s, key);
    end > key && s.get(end) == Some(&':')
}

// ─── the tracking keys anywhere: query strings and bare pairs ────────────────
//
// r'\b(utm_\w+|fbclid|ttp|_?fbp|_?fbc)=([^&\s;]+)'
// r'\b(utm_\w+|fbclid|ttp|_?fbp|_?fbc|gclid|gbraid|wbraid):\s*((?:(?!,\s*\w+:)[^;\n\r])+)'
//
// Case-sensitive, both. Google's click ids are the bare pattern's alone
// (`_GOOGLE_CLICK_IDS`, r3): none is a prefix of another key or of each
// other, so trying them last changes nothing the other alternatives match.

/// Where each alternative of `(utm_\w+|fbclid|ttp|_?fbp|_?fbc)` that
/// matches at `at` ends, in the order the engine tries them: `utm_\w+` with
/// its whole run (a shorter one leaves a word character where `=` or `:`
/// must be), and `_?` first with its underscore, then without.
fn tracking_key_ends(s: &[char], at: usize) -> Vec<usize> {
    let exact = |from: usize, word: &str| {
        let len = word.chars().count();
        (from + len <= s.len() && s[from..from + len].iter().copied().eq(word.chars()))
            .then_some(from + len)
    };
    let mut ends = Vec::new();
    if let Some(prefix_end) = exact(at, "utm_") {
        let end = word_run(s, prefix_end);
        if end > prefix_end {
            ends.push(end);
        }
    }
    ends.extend(exact(at, "fbclid"));
    ends.extend(exact(at, "ttp"));
    for cookie in ["fbp", "fbc"] {
        if s.get(at) == Some(&'_') {
            ends.extend(exact(at + 1, cookie));
        }
        ends.extend(exact(at, cookie));
    }
    ends
}

/// `\b` at `at`: a word character on one side and not on the other, the
/// ends of the text being no word character, and never in an empty text.
fn at_word_boundary(s: &[char], at: usize) -> bool {
    if s.is_empty() {
        return false;
    }
    let before = at > 0 && py::is_word(s[at - 1]);
    let after = at < s.len() && py::is_word(s[at]);
    before != after
}

/// The query-string pattern at `at`: the key, `=`, and `[^&\s;]+`, greedy.
fn query_pair_at(s: &[char], at: usize) -> Option<Match> {
    if !at_word_boundary(s, at) {
        return None;
    }
    tracking_key_ends(s, at).into_iter().find_map(|key_end| {
        if s.get(key_end) != Some(&'=') {
            return None;
        }
        let start = key_end + 1;
        let mut end = start;
        while end < s.len() && !(matches!(s[end], '&' | ';') || py::isspace(s[end])) {
            end += 1;
        }
        (end > start).then_some(Match {
            key: at..key_end,
            value: start..end,
        })
    })
}

/// `core.utm_classify._GOOGLE_CLICK_IDS`: Google Ads' click ids, which only
/// the bare pattern reads and which make an untagged order Google Ads.
const GOOGLE_CLICK_IDS: [&str; 3] = ["gclid", "gbraid", "wbraid"];

/// The bare pattern at `at`: the key, `:`, and the block's value.
fn bare_pair_at(s: &[char], at: usize) -> Option<Match> {
    if !at_word_boundary(s, at) {
        return None;
    }
    let google = GOOGLE_CLICK_IDS.iter().filter_map(|id| {
        let len = id.chars().count();
        (at + len <= s.len() && s[at..at + len].iter().copied().eq(id.chars())).then_some(at + len)
    });
    tracking_key_ends(s, at)
        .into_iter()
        .chain(google)
        .find_map(|key_end| match s.get(key_end) {
            Some(&':') => value_after(s, at..key_end, key_end + 1),
            _ => None,
        })
}

/// Where the run of word characters from `from` ends.
fn word_run(s: &[char], from: usize) -> usize {
    from + s.get(from..).map_or(0, |rest| {
        rest.iter().take_while(|c| py::is_word(**c)).count()
    })
}

/// Where the run of `\s` characters from `from` ends.
fn space_run(s: &[char], from: usize) -> usize {
    from + s.get(from..).map_or(0, |rest| {
        rest.iter().take_while(|c| py::isspace(**c)).count()
    })
}

// ─── classify_traffic ────────────────────────────────────────────────────────

/// `classify_traffic(utm_data)`: `(traffic_type, platform)`, by the same
/// rules in the same order, each comparing the values as `str.lower()`
/// lowercases them.
pub fn classify(parsed: &[(String, String)]) -> (&'static str, &'static str) {
    let value = |key: &str| {
        parsed
            .iter()
            .find(|(taken, _)| taken == key)
            .map_or("", |(_, value)| value.as_str())
    };
    let has = |key: &str| parsed.iter().any(|(taken, _)| taken == key);
    let source = py::lower(value("utm_source"));
    let medium = py::lower(value("utm_medium"));
    let campaign = py::lower(value("utm_campaign"));
    let content = py::lower(value("utm_content"));
    let (source, medium, campaign) = (source.as_str(), medium.as_str(), campaign.as_str());

    // 1. A sales manager's tag.
    if campaign.starts_with("sales_manager_") {
        return ("manager", "manager");
    }
    // 2. Email.
    if matches!(source, "klaviyo" | "email") || matches!(medium, "email" | "klaviyo") {
        return ("organic", "email");
    }
    // 3. Facebook's own ad tags.
    if source.starts_with("fbads")
        || source.starts_with("fb_ads")
        || matches!(source, "fbsales" | "salesfb")
        || medium.starts_with("fbads")
        || medium.starts_with("facebook_ads")
        || matches!(medium, "fbsales" | "salescpcfb" | "cpcfb")
        || campaign.starts_with("fbads")
        || content.contains("facebook_ua")
        || source.contains("advantage")
        || campaign.contains("advantage")
        || source.contains("adventage")
        || campaign.contains("adventage")
    {
        return ("paid_confirmed", "facebook");
    }
    // 4. Facebook, paid.
    if matches!(source, "facebook" | "fb")
        && matches!(medium, "paid" | "cpc" | "paid_social" | "sales")
    {
        return ("paid_confirmed", "facebook");
    }
    // 5. A funnel stage in the campaign's name.
    if !campaign.is_empty() && funnel_stage(campaign) {
        if source.starts_with("fb") || source.contains("facebook") {
            return ("paid_confirmed", "facebook");
        }
        return ("paid_confirmed", "tiktok");
    }
    // 6. TikTok, paid.
    if source == "tiktok" && matches!(medium, "paid" | "cpc") {
        return ("paid_confirmed", "tiktok");
    }
    // 7. Google Ads.
    if source == "google" && (medium.starts_with("cpc") || py::isdigit(campaign)) {
        return ("paid_confirmed", "google");
    }
    // 8. Google's free listings.
    if source == "google" && medium == "product_sync" {
        return ("organic", "google");
    }
    // 9. Instagram.
    if matches!(source, "ig" | "instagram") {
        return ("organic", "instagram");
    }
    // 10. Facebook, organic.
    if source == "facebook" && matches!(medium, "social" | "organic") {
        return ("organic", "facebook");
    }
    // 11. TikTok, organic.
    if source == "tiktok" && matches!(medium, "social" | "organic" | "") {
        return ("organic", "tiktok");
    }
    // 12. An AI assistant.
    const AI_PREFIXES: [&str; 8] = [
        "chatgpt",
        "openai",
        "perplexity",
        "claude",
        "gemini",
        "copilot",
        "meta.ai",
        "you.com",
    ];
    if AI_PREFIXES.iter().any(|prefix| source.starts_with(prefix)) {
        if matches!(medium, "cpc" | "paid" | "ppc") || medium.starts_with("paid") {
            return ("paid_confirmed", "ai");
        }
        return ("organic", "ai");
    }
    // A source or a medium no rule above knows.
    if !source.is_empty() || !medium.is_empty() {
        // `re.split(r'[_\-\s]', source)`.
        let tokens: HashSet<&str> = source
            .split(|c: char| c == '_' || c == '-' || py::isspace(c))
            .collect();
        let any = |words: &[&str]| words.iter().any(|word| tokens.contains(word));
        let platform = if any(&["facebook", "fb", "fbads", "fbsales", "salesfb"]) {
            "facebook"
        } else if any(&["tiktok", "tt", "ttads"]) {
            "tiktok"
        } else if any(&["google"]) {
            "google"
        } else if any(&["instagram", "insta", "ig"]) {
            "instagram"
        } else if any(&["telegram"]) {
            "telegram"
        } else {
            "other"
        };
        if matches!(medium, "cpc" | "paid" | "ppc")
            || medium.starts_with("cpc")
            || medium.starts_with("paid")
        {
            return ("paid_likely", platform);
        }
        if matches!(medium, "social" | "organic" | "referral") {
            return ("organic", platform);
        }
        return ("unknown", platform);
    }
    // 12. Google's ad click ids, when no tag said anything (r3).
    if GOOGLE_CLICK_IDS.iter().any(|id| has(id)) {
        return ("paid_confirmed", "google");
    }
    // 13–14. Meta's click id and the cookies: pixel-only (r3; `_fbc` and
    // `fbclid` were likely-paid Facebook until then).
    if has("_fbc") || has("fbclid") || has("_fbp") || has("ttp") {
        return ("pixel_only", "unattributed");
    }
    ("unknown", "unattributed")
}

/// Rule 5's `re.search(r'(?:^|[\s_|])(?:tof|mof|bof)(?:[\s_|]|$)|\| ss \||\| retarget|\| dynamic', campaign)`.
/// A search only answers whether, so each alternative is asked on its own.
/// `$` before a newline that ends the text adds nothing: the newline is
/// `\s` and matches the class.
fn funnel_stage(campaign: &str) -> bool {
    let s: Vec<char> = campaign.chars().collect();
    let edge = |c: char| c == '_' || c == '|' || py::isspace(c);
    let staged = s.windows(3).enumerate().any(|(at, stage)| {
        matches!(stage, ['t' | 'm' | 'b', 'o', 'f'])
            && (at == 0 || edge(s[at - 1]))
            && s.get(at + 3).is_none_or(|c| edge(*c))
    });
    staged
        || campaign.contains("| ss |")
        || campaign.contains("| retarget")
        || campaign.contains("| dynamic")
}

// ─── utm_columns ─────────────────────────────────────────────────────────────

/// `utm_columns(comment)`: the row `silver.order_utm` stores for the
/// comment. A comment with nothing to parse — None included — is a row of
/// NULLs, never `classify({})`'s verdict, so the readers' COALESCE falls
/// through to the order's source.
pub fn columns(comment: Option<&str>) -> Row {
    let parsed = parse(comment.unwrap_or(""));
    if parsed.is_empty() {
        return Row::default();
    }
    let (traffic_type, platform) = classify(&parsed);
    let value = |key: &str| {
        parsed
            .iter()
            .find(|(taken, _)| taken == key)
            .map(|(_, value)| value.clone())
    };
    [
        value("utm_source"),
        value("utm_medium"),
        value("utm_campaign"),
        value("utm_content"),
        value("utm_term"),
        value("utm_lang"),
        value("_fbp"),
        value("_fbc"),
        value("ttp"),
        value("fbclid"),
        Some(traffic_type.to_owned()),
        Some(platform.to_owned()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_letter_read_without_case_is_the_interpreters() {
        // A letter missing from `contract/py.json` would be matched as
        // itself alone, in silence.
        let asked: HashSet<char> = "utm_fbtpcli".chars().collect();
        let known: HashSet<char> = py::letters_ignoring_case().into_iter().collect();
        assert!(asked.is_subset(&known), "{:?}", asked.difference(&known));
    }

    #[test]
    fn a_comment_without_tags_is_a_row_of_nulls() {
        assert_eq!(columns(None), Row::default());
        assert_eq!(columns(Some("")), Row::default());
        assert_eq!(columns(Some("UTM:")), Row::default());
    }

    #[test]
    fn a_capital_line_ends_the_block_unless_it_names_a_tracking_key() {
        let pair = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        assert_eq!(
            parse("UTM: utm_source: ig\nFbp: fb.1\nDelivery: x"),
            vec![pair("utm_source", "ig"), pair("_fbp", "fb.1")]
        );
    }
}
