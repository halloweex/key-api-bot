//! The tables `core.gender` reads, as `tests/rust_gender_contract.py`
//! exports them into `contract/gender_tables.json`: embedded at build, read
//! once, and never a second copy written by hand.
//!
//! The name sets are the ones `core.gender` builds at import, folded and
//! after its own algebra (the unisex names and the names both lists claim
//! taken out of each side), so that algebra stays Python's. Python's file
//! `core/gender_data.py` is the one source of every entry, and
//! `tests/unit/test_rust_gender_contract.py` fails the day this file is not
//! what Python holds.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use serde_json::Value;

use super::text::{Ranges, Text};

/// The file, as built into this binary.
pub const TABLES_JSON: &str = include_str!("../../../../contract/gender_tables.json");

/// Everything the classifier reads.
#[derive(Debug)]
pub struct Tables {
    /// `RULES_VERSION` of the Python that wrote the file.
    pub rules_version: i64,
    /// `unicodedata.unidata_version` of that Python.
    pub unicode_version: String,
    // Normalisation, tokens, folding.
    pub zero_width: HashSet<char>,
    pub punct: HashSet<char>,
    pub fold: HashMap<char, String>,
    pub homoglyph: HashMap<char, char>,
    // The folded sets.
    pub female: HashSet<String>,
    pub male: HashSet<String>,
    pub male_vowel: HashSet<String>,
    pub male_o: HashSet<String>,
    pub female_consonant: HashSet<String>,
    pub ambiguous: HashSet<String>,
    pub organisation: HashSet<String>,
    pub non_person: HashSet<String>,
    pub sole_trader: HashSet<String>,
    pub surnames: HashSet<String>,
    // Endings.
    pub vowel_female_endings: Vec<char>,
    pub ambiguous_endings: Vec<char>,
    pub consonants: Vec<char>,
    pub patronymic_female: Vec<String>,
    pub patronymic_male: Vec<String>,
    pub patronymic_female_latin: Vec<String>,
    pub patronymic_male_latin: Vec<String>,
    pub surname_shapes: Vec<String>,
    pub surname_shapes_latin: Vec<String>,
    pub surname_female_marked: Vec<String>,
    pub surname_male_marked: Vec<String>,
    pub surname_invariant: Vec<String>,
    // `core.gender`'s three character classes.
    pub cyrillic: Ranges,
    pub latin: Ranges,
    pub digit: Ranges,
    /// CPython's `str.lower()` and NFC.
    pub text: Text,
}

static EMBEDDED: LazyLock<Result<Tables, String>> = LazyLock::new(|| Tables::parse(TABLES_JSON));

/// The tables built into this binary, read on first use.
pub fn embedded() -> Result<&'static Tables, String> {
    EMBEDDED.as_ref().map_err(Clone::clone)
}

fn field<'a>(json: &'a Value, key: &str) -> Result<&'a Value, String> {
    json.get(key)
        .ok_or_else(|| format!("gender tables: no {key}"))
}

fn list<'a>(json: &'a Value, key: &str) -> Result<&'a [Value], String> {
    field(json, key)?
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| format!("gender tables: {key} is not a list"))
}

fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .as_str()
        .ok_or_else(|| format!("gender tables: {key} holds a value that is not text"))
}

fn number(value: &Value, key: &str) -> Result<u32, String> {
    value
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| format!("gender tables: {key} holds a value that is not a code point"))
}

fn scalar(value: &Value, key: &str) -> Result<char, String> {
    let cp = number(value, key)?;
    char::from_u32(cp).ok_or_else(|| format!("gender tables: {key} holds {cp:#x}, no scalar"))
}

fn pair<'a>(value: &'a Value, key: &str, width: usize) -> Result<&'a [Value], String> {
    value
        .as_array()
        .map(Vec::as_slice)
        .filter(|items| items.len() == width)
        .ok_or_else(|| format!("gender tables: {key} holds an entry that is not {width} long"))
}

fn texts(json: &Value, key: &str) -> Result<Vec<String>, String> {
    list(json, key)?
        .iter()
        .map(|v| text(v, key).map(str::to_owned))
        .collect()
}

fn set(json: &Value, key: &str) -> Result<HashSet<String>, String> {
    Ok(texts(json, key)?.into_iter().collect())
}

/// A list of one-character texts.
fn chars(json: &Value, key: &str) -> Result<Vec<char>, String> {
    list(json, key)?
        .iter()
        .map(|v| {
            let mut found = text(v, key)?.chars();
            match (found.next(), found.next()) {
                (Some(c), None) => Ok(c),
                _ => Err(format!(
                    "gender tables: {key} holds more than one character"
                )),
            }
        })
        .collect()
}

/// A list of code points.
fn scalars(json: &Value, key: &str) -> Result<HashSet<char>, String> {
    list(json, key)?.iter().map(|v| scalar(v, key)).collect()
}

fn ranges(json: &Value, key: &str) -> Result<Ranges, String> {
    let ranges = list(json, key)?
        .iter()
        .map(|v| {
            let range = pair(v, key, 2)?;
            Ok((number(&range[0], key)?, number(&range[1], key)?))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ranges::new(ranges).map_err(|e| format!("gender tables: {key}: {e}"))
}

/// `[[code point, [code points]], …]`.
fn expansions(json: &Value, key: &str) -> Result<HashMap<char, Vec<char>>, String> {
    list(json, key)?
        .iter()
        .map(|v| {
            let entry = pair(v, key, 2)?;
            let to = entry[1]
                .as_array()
                .ok_or_else(|| format!("gender tables: {key} maps to a value that is not a list"))?
                .iter()
                .map(|c| scalar(c, key))
                .collect::<Result<Vec<_>, String>>()?;
            Ok((scalar(&entry[0], key)?, to))
        })
        .collect()
}

impl Tables {
    /// The file's contents, refused whole when any entry is not what the
    /// generator writes.
    pub fn parse(source: &str) -> Result<Tables, String> {
        let json: Value =
            serde_json::from_str(source).map_err(|e| format!("gender tables: {e}"))?;
        let rules_version = field(&json, "rules_version")?
            .as_i64()
            .ok_or("gender tables: rules_version is not a number")?;
        let unicode_version = text(field(&json, "unicode_version")?, "unicode_version")?.to_owned();
        let fold = list(&json, "fold")?
            .iter()
            .map(|v| {
                let entry = pair(v, "fold", 2)?;
                Ok((
                    scalar(&entry[0], "fold")?,
                    text(&entry[1], "fold")?.to_owned(),
                ))
            })
            .collect::<Result<HashMap<_, _>, String>>()?;
        let homoglyph = list(&json, "homoglyph")?
            .iter()
            .map(|v| {
                let entry = pair(v, "homoglyph", 2)?;
                Ok((
                    scalar(&entry[0], "homoglyph")?,
                    scalar(&entry[1], "homoglyph")?,
                ))
            })
            .collect::<Result<HashMap<_, _>, String>>()?;
        let ccc = list(&json, "ccc")?
            .iter()
            .map(|v| {
                let entry = pair(v, "ccc", 3)?;
                let class = u8::try_from(number(&entry[2], "ccc")?)
                    .map_err(|_| "gender tables: a combining class past 255".to_owned())?;
                Ok((number(&entry[0], "ccc")?, number(&entry[1], "ccc")?, class))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let composition = list(&json, "composition")?
            .iter()
            .map(|v| {
                let entry = pair(v, "composition", 3)?;
                Ok((
                    (
                        scalar(&entry[0], "composition")?,
                        scalar(&entry[1], "composition")?,
                    ),
                    scalar(&entry[2], "composition")?,
                ))
            })
            .collect::<Result<HashMap<_, _>, String>>()?;
        let text = Text::new(
            expansions(&json, "lower")?,
            ranges(&json, "case_ignorable")?,
            ranges(&json, "cased")?,
            ccc,
            expansions(&json, "decomposition")?,
            composition,
        )
        .map_err(|e| format!("gender tables: {e}"))?;
        Ok(Tables {
            rules_version,
            unicode_version,
            zero_width: scalars(&json, "zero_width")?,
            punct: scalars(&json, "punct")?,
            fold,
            homoglyph,
            female: set(&json, "female")?,
            male: set(&json, "male")?,
            male_vowel: set(&json, "male_vowel")?,
            male_o: set(&json, "male_o")?,
            female_consonant: set(&json, "female_consonant")?,
            ambiguous: set(&json, "ambiguous")?,
            organisation: set(&json, "organisation")?,
            non_person: set(&json, "non_person")?,
            sole_trader: set(&json, "sole_trader")?,
            surnames: set(&json, "surnames")?,
            vowel_female_endings: chars(&json, "vowel_female_endings")?,
            ambiguous_endings: chars(&json, "ambiguous_endings")?,
            consonants: chars(&json, "consonants")?,
            patronymic_female: texts(&json, "patronymic_female")?,
            patronymic_male: texts(&json, "patronymic_male")?,
            patronymic_female_latin: texts(&json, "patronymic_female_latin")?,
            patronymic_male_latin: texts(&json, "patronymic_male_latin")?,
            surname_shapes: texts(&json, "surname_shapes")?,
            surname_shapes_latin: texts(&json, "surname_shapes_latin")?,
            surname_female_marked: texts(&json, "surname_female_marked")?,
            surname_male_marked: texts(&json, "surname_male_marked")?,
            surname_invariant: texts(&json, "surname_invariant")?,
            cyrillic: ranges(&json, "cyrillic")?,
            latin: ranges(&json, "latin")?,
            digit: ranges(&json, "digit")?,
            text,
        })
    }
}
