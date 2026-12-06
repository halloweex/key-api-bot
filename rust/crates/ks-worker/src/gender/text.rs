//! What CPython 3.14 does to a name's text before `core.gender` reads a
//! token of it: `unicodedata.normalize('NFC', …)` and `str.lower()`, from
//! the tables `tests/rust_gender_contract.py` measures out of the
//! interpreter itself (`contract/gender_tables.json`).
//!
//! Not Rust's own. `char::to_lowercase` follows the toolchain's Unicode,
//! and `unicode-normalization` (in Cargo.lock through sqlx) is Unicode 18,
//! where CPython 3.14's database is 16.0.0: a mark or a letter added since
//! would normalise or lowercase there and not in Python. Here it does
//! neither, as in Python, because the data is Python's. `\s` and
//! `str.strip()` are [`crate::py::isspace`] and [`crate::py::strip`], which
//! the contract holds to the same interpreter.
//!
//! Each algorithm is CPython's own loop, not a textbook's: the composition
//! keeps CPython's skipped positions and its Hangul shortcut, the reordering
//! its insertion sort, the capital sigma its two scans
//! (`Modules/unicodedata.c` `nfc_nfkc` and `nfd_nfkd`,
//! `Objects/unicodeobject.c` `handle_capital_sigma`).

use std::collections::{HashMap, HashSet};

/// Sorted, disjoint, inclusive code point ranges.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ranges(Vec<(u32, u32)>);

impl Ranges {
    /// The ranges, refused unless each is ordered and they are sorted and
    /// disjoint: a binary search over anything else answers wrong in silence.
    pub fn new(ranges: Vec<(u32, u32)>) -> Result<Ranges, String> {
        let mut previous: Option<u32> = None;
        for &(start, end) in &ranges {
            if start > end || previous.is_some_and(|p| start <= p) {
                return Err(format!("ranges out of order at {start:#x}..={end:#x}"));
            }
            previous = Some(end);
        }
        Ok(Ranges(ranges))
    }

    pub fn contains(&self, c: char) -> bool {
        let cp = c as u32;
        let i = self.0.partition_point(|&(start, _)| start <= cp);
        i > 0 && cp <= self.0[i - 1].1
    }

    pub fn as_slice(&self) -> &[(u32, u32)] {
        &self.0
    }
}

// Hangul, which CPython composes and decomposes by arithmetic, as Unicode's
// chapter 3 does.
const S_BASE: u32 = 0xAC00;
const L_BASE: u32 = 0x1100;
const V_BASE: u32 = 0x1161;
const T_BASE: u32 = 0x11A7;
const L_COUNT: u32 = 19;
const V_COUNT: u32 = 21;
const T_COUNT: u32 = 28;
const N_COUNT: u32 = V_COUNT * T_COUNT;
const S_COUNT: u32 = L_COUNT * N_COUNT;

const CAPITAL_SIGMA: char = '\u{3a3}';
const SMALL_SIGMA: char = '\u{3c3}';
const FINAL_SIGMA: char = '\u{3c2}';

/// CPython 3.14's case and normalisation data, as the classifier reads it.
#[derive(Debug)]
pub struct Text {
    /// `str.lower()` of each character it changes but the capital sigma.
    lower: HashMap<char, Vec<char>>,
    /// Case_Ignorable, and Cased less it: what the sigma's scans read.
    case_ignorable: Ranges,
    cased: Ranges,
    /// The canonical combining class of every character that has one.
    ccc: Vec<(u32, u32, u8)>,
    /// Every canonical decomposition one level deep, Hangul aside.
    decomposition: HashMap<char, Vec<char>>,
    /// The pairs NFC composes, and their two sides.
    composition: HashMap<(char, char), char>,
    first: HashSet<char>,
    last: HashSet<char>,
}

impl Text {
    pub fn new(
        lower: HashMap<char, Vec<char>>,
        case_ignorable: Ranges,
        cased: Ranges,
        ccc: Vec<(u32, u32, u8)>,
        decomposition: HashMap<char, Vec<char>>,
        composition: HashMap<(char, char), char>,
    ) -> Result<Text, String> {
        let mut previous: Option<u32> = None;
        for &(start, end, class) in &ccc {
            if start > end || class == 0 || previous.is_some_and(|p| start <= p) {
                return Err(format!(
                    "combining classes out of order at {start:#x}..={end:#x}"
                ));
            }
            previous = Some(end);
        }
        let first = composition.keys().map(|&(first, _)| first).collect();
        let last = composition.keys().map(|&(_, last)| last).collect();
        Ok(Text {
            lower,
            case_ignorable,
            cased,
            ccc,
            decomposition,
            composition,
            first,
            last,
        })
    }

    /// `unicodedata.combining(c)`.
    pub fn combining(&self, c: char) -> u8 {
        let cp = c as u32;
        let i = self.ccc.partition_point(|&(start, _, _)| start <= cp);
        match i.checked_sub(1).map(|i| self.ccc[i]) {
            Some((_, end, class)) if cp <= end => class,
            _ => 0,
        }
    }

    /// `text.lower()`.
    pub fn lower(&self, text: &str) -> String {
        let chars: Vec<char> = text.chars().collect();
        let mut out = String::with_capacity(text.len());
        for (i, &c) in chars.iter().enumerate() {
            if c == CAPITAL_SIGMA {
                out.push(self.capital_sigma(&chars, i));
            } else if let Some(lowered) = self.lower.get(&c) {
                out.extend(lowered);
            } else {
                out.push(c);
            }
        }
        out
    }

    /// `handle_capital_sigma`: final when a cased character comes before it
    /// and none after, case-ignorable characters skipped both ways, reading
    /// the text as given, never as lowered.
    fn capital_sigma(&self, chars: &[char], i: usize) -> char {
        let mut before = chars[..i]
            .iter()
            .rev()
            .filter(|c| !self.case_ignorable.contains(**c));
        let mut is_final = before.next().is_some_and(|c| self.cased.contains(*c));
        if is_final && i + 1 < chars.len() {
            let mut after = chars[i + 1..]
                .iter()
                .filter(|c| !self.case_ignorable.contains(**c));
            is_final = after.next().is_none_or(|c| !self.cased.contains(*c));
        }
        if is_final { FINAL_SIGMA } else { SMALL_SIGMA }
    }

    /// `unicodedata.normalize('NFC', text)`.
    pub fn nfc(&self, text: &str) -> String {
        if text.chars().all(|c| self.inert(c)) {
            return text.to_owned();
        }
        let mut decomposed = Vec::with_capacity(text.len());
        for c in text.chars() {
            self.decompose(c, &mut decomposed);
        }
        self.reorder(&mut decomposed);
        self.compose(&decomposed)
    }

    /// A character NFC leaves where it is: it does not decompose, sorts
    /// with nothing and composes onto nothing before it. A text of these
    /// alone is its own NFC, which is what CPython's quick check answers.
    fn inert(&self, c: char) -> bool {
        let cp = c as u32;
        !(S_BASE..S_BASE + S_COUNT).contains(&cp)
            && !(V_BASE..V_BASE + V_COUNT).contains(&cp)
            && !(T_BASE + 1..T_BASE + T_COUNT).contains(&cp)
            && !self.decomposition.contains_key(&c)
            && !self.last.contains(&c)
            && self.combining(c) == 0
    }

    /// `nfd_nfkd`'s expansion of one character, canonical only.
    fn decompose(&self, c: char, out: &mut Vec<char>) {
        let cp = c as u32;
        if (S_BASE..S_BASE + S_COUNT).contains(&cp) {
            let index = cp - S_BASE;
            let jamo = [
                L_BASE + index / N_COUNT,
                V_BASE + (index % N_COUNT) / T_COUNT,
                T_BASE + index % T_COUNT,
            ];
            let count = if jamo[2] == T_BASE { 2 } else { 3 };
            out.extend(jamo[..count].iter().filter_map(|&j| char::from_u32(j)));
            return;
        }
        match self.decomposition.get(&c) {
            Some(parts) => {
                for &part in parts {
                    self.decompose(part, out);
                }
            }
            None => out.push(c),
        }
    }

    /// `nfd_nfkd`'s canonical ordering: an insertion sort that moves a mark
    /// back past every mark of a higher class and stops at a starter.
    fn reorder(&self, text: &mut [char]) {
        let Some(&head) = text.first() else {
            return;
        };
        let mut previous = self.combining(head);
        for i in 1..text.len() {
            let current = self.combining(text[i]);
            if previous == 0 || current == 0 || previous <= current {
                previous = current;
                continue;
            }
            let mut o = i - 1;
            loop {
                text.swap(o + 1, o);
                if o == 0 {
                    break;
                }
                o -= 1;
                let before = self.combining(text[o]);
                if before == 0 || before <= current {
                    break;
                }
            }
            previous = self.combining(text[i]);
        }
    }

    /// `nfc_nfkc`'s composition of decomposed, ordered text.
    fn compose(&self, text: &[char]) -> String {
        let len = text.len();
        let mut out = String::with_capacity(len * 2);
        let mut skipped: Vec<usize> = Vec::new();
        let mut i = 0;
        while i < len {
            if let Some(at) = skipped.iter().position(|&s| s == i) {
                skipped.swap_remove(at);
                i += 1;
                continue;
            }
            let code = text[i] as u32;
            // Hangul: a modern leading consonant and vowel, and a trailing
            // consonant if one follows. Never an LV syllable and a T: the
            // text is decomposed.
            if (L_BASE..L_BASE + L_COUNT).contains(&code)
                && i + 1 < len
                && (V_BASE..V_BASE + V_COUNT).contains(&(text[i + 1] as u32))
            {
                let l_index = code - L_BASE;
                let v_index = text[i + 1] as u32 - V_BASE;
                let mut syllable = S_BASE + (l_index * V_COUNT + v_index) * T_COUNT;
                i += 2;
                if i < len {
                    let t = text[i] as u32;
                    if T_BASE < t && t < T_BASE + T_COUNT {
                        syllable += t - T_BASE;
                        i += 1;
                    }
                }
                out.extend(char::from_u32(syllable));
                continue;
            }
            if !self.first.contains(&text[i]) {
                out.push(text[i]);
                i += 1;
                continue;
            }
            let mut base = text[i];
            let mut i1 = i + 1;
            let mut blocking = 0u8;
            while i1 < len {
                let next = text[i1];
                let class = self.combining(next);
                if blocking != 0 {
                    if class == 0 {
                        break;
                    }
                    if blocking >= class {
                        i1 += 1;
                        continue;
                    }
                }
                match self.composition.get(&(base, next)) {
                    None => {
                        if class == 0 {
                            break;
                        }
                        blocking = class;
                        i1 += 1;
                    }
                    Some(&composite) => {
                        base = composite;
                        skipped.push(i1);
                        i1 += 1;
                        if !self.first.contains(&base) {
                            break;
                        }
                    }
                }
            }
            out.push(base);
            i += 1;
        }
        out
    }
}
