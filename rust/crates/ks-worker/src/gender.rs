//! Chain 4's gender verdicts in Rust: `core.gender.classify`, ported so the
//! buyers' live write decides each buyer's verdict in its own transaction,
//! as `core.pg_buyers_write.upsert_buyers` does (the owner's decision of
//! 2026-12-05). The live write ([`crate::landing::buyers::live`]) calls it
//! once a person has switched the buyers to Rust; besides, the contract, the
//! harness and `ks-worker gender-check`. Python's hourly derivation
//! (`derive_gender_pg`) stays Python's whatever the switch says.
//!
//! TWO COPIES, ONE SET OF RULES
//!
//! Python's hourly derivation (`derive_gender_pg`) keeps Python's copy, so a
//! name must get the same four values from both: `gender`, `method`,
//! `confidence` and `decided_from`, what `app.buyer_gender` stores beside
//! `rules_version`. Three things hold them together:
//!
//! - **The tables are Python's.** `core/gender_data.py` is their one source.
//!   `tests/rust_gender_contract.py` exports the sets `core.gender` folds at
//!   import, its maps, endings and character classes, and what CPython 3.14
//!   does to the text, into `contract/gender_tables.json`, which this
//!   module embeds ([`tables`]); nothing here is a list written by hand.
//! - **The code follows Python's line for line**, and pins the digest of
//!   `core/gender.py`'s code it was ported from ([`PORTED_FROM`]). Any change
//!   to that code changes the digest in `contract/gender.json`, and
//!   `cargo test` fails until the change is ported and the pin moved. A
//!   change to the tables or to [`RULES_VERSION`] regenerates both files in
//!   the same change, or `tests/unit/test_rust_gender_contract.py` fails.
//! - **Every case of the contract, and a seeded draw of names in CI, are
//!   decided by both and compared**, tolerance zero
//!   (`tests/gender_contract.rs`, `tests/integration/test_rust_gender.py`).
//!
//! THE TEXT IS CPYTHON'S
//!
//! A name is normalised and lowered before any rule reads it, and Rust's own
//! answers there are not Python's: `unicodedata.normalize('NFC')` reads
//! Unicode 16.0.0 in Python 3.14, the `unicode-normalization` crate
//! Unicode 18, Rust's `to_lowercase` the toolchain's; `\s` and
//! `str.strip()` take U+001C..U+001F, which Rust's whitespace leaves out;
//! `\d` is every Unicode decimal digit. So the normalisation, the case
//! mapping (the final sigma included) and the digits come from tables
//! measured out of the interpreter ([`text`]), and the whitespace is
//! [`crate::py::isspace`], held to the same interpreter by the contract.
//! The patterns are read for what Python's `re` makes of them: `(…|…)$` is
//! a list of endings, where `$` also matches before a final newline (no
//! token holds one: a newline is whitespace, and splits).
//!
//! WHERE THIS PORT CANNOT SAY WHAT PYTHON DOES
//!
//! Nowhere a buyer's name can reach. What it takes is `Option<&str>`, the
//! value `bronze.buyers.full_name` holds, and every such value is decided as
//! Python decides it, NUL and every other code point included. Two inputs
//! Python takes cannot be given here at all, and neither can come from
//! Postgres:
//!
//! - a `str` holding a lone surrogate: Postgres TEXT is UTF-8, and a Rust
//!   `str` and serde_json refuse one;
//! - a value that is not text or None: `classify` raises `TypeError` on it,
//!   and the column is TEXT.
//!
//! The one refusal is [`Unported`]: the embedded tables could not be read,
//! or were written for another `RULES_VERSION`. A tested build cannot carry
//! either (the contract test reads the same file). The live write that meets
//! one refuses its batch whole, with a reason the night's check counts, and
//! Python writes it and decides its verdicts itself.
//!
//! WHAT PYTHON DOES THAT THIS KEEPS
//!
//! Each is Python's behaviour, ported as it is, and named so nobody reads it
//! as the port's:
//!
//! - a given name whose morphology the surname contradicts is not refused:
//!   the surname's own marking then decides, so a female-shaped given name
//!   beside a male-marked surname is male (`surname_marking`);
//! - the Latin unisex names (Sasha, Zhenya, Valya, Shura) are recognised as
//!   unisex by the dictionary, but morphology reads their homoglyph
//!   rendering, which the unisex list does not hold, and calls them female;
//! - a stripped sole-trader marker or a token with digits still votes when
//!   the role is unresolved, so `ФОП` (a consonant) refuses a row the two
//!   surnames beside it would have called female;
//! - the male exception lists are folded into the dictionary at import, so
//!   their two morphology rules can never decide: kept, as Python keeps
//!   them, and named unreachable by the contract's coverage test.

pub mod check;
pub mod tables;
pub mod text;

use std::collections::HashSet;

use crate::py;
use tables::Tables;

/// `core.gender.RULES_VERSION`: stamped on every verdict, and bumped by
/// Python whenever a table or a rule moves a stored verdict. The embedded
/// tables must carry the same.
pub const RULES_VERSION: i32 = 1;

/// sha256 of `core/gender.py`'s code this module was ported from: its syntax
/// tree without docstrings (`tests/rust_gender_contract.py`'s
/// `logic_digest`). A change to that code fails `cargo test` here until it
/// is ported and this moves with it.
pub const PORTED_FROM: &str = "b9787aa1327b862090c03f5015900217ffe0597d4dbec0f0025d58b8e3aec7e7";

/// `core.gender.GENDERS`, strongest-first `CONFIDENCE_LADDER`: the values
/// the stored columns may hold.
pub const GENDERS: [Gender; 2] = [Gender::Female, Gender::Male];
pub const CONFIDENCE_LADDER: [Confidence; 3] =
    [Confidence::Certain, Confidence::High, Confidence::Medium];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Gender {
    Female,
    Male,
}

impl Gender {
    pub fn as_str(self) -> &'static str {
        match self {
            Gender::Female => "f",
            Gender::Male => "m",
        }
    }
}

/// Which layer decided, or which kind of refusal it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    EmptyName,
    Organisation,
    NonPerson,
    Patronymic,
    Dictionary,
    DictionaryLatin,
    GivenMorphology,
    RoleFreeAgreement,
    SurnameMarking,
    RoleUnresolved,
    Unknown,
}

impl Method {
    pub const ALL: [Method; 11] = [
        Method::EmptyName,
        Method::Organisation,
        Method::NonPerson,
        Method::Patronymic,
        Method::Dictionary,
        Method::DictionaryLatin,
        Method::GivenMorphology,
        Method::RoleFreeAgreement,
        Method::SurnameMarking,
        Method::RoleUnresolved,
        Method::Unknown,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Method::EmptyName => "empty_name",
            Method::Organisation => "organisation",
            Method::NonPerson => "non_person",
            Method::Patronymic => "patronymic",
            Method::Dictionary => "dictionary",
            Method::DictionaryLatin => "dictionary_latin",
            Method::GivenMorphology => "given_morphology",
            Method::RoleFreeAgreement => "role_free_agreement",
            Method::SurnameMarking => "surname_marking",
            Method::RoleUnresolved => "role_unresolved",
            Method::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Confidence {
    Certain,
    High,
    Medium,
}

impl Confidence {
    pub fn as_str(self) -> &'static str {
        match self {
            Confidence::Certain => "certain",
            Confidence::High => "high",
            Confidence::Medium => "medium",
        }
    }
}

/// The role a verdict came from, never the token: this value is disclosable
/// on a subject access request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecidedFrom {
    Patronymic,
    Given,
    Agreement,
    Surname,
}

impl DecidedFrom {
    pub const ALL: [DecidedFrom; 4] = [
        DecidedFrom::Patronymic,
        DecidedFrom::Given,
        DecidedFrom::Agreement,
        DecidedFrom::Surname,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            DecidedFrom::Patronymic => "patronymic",
            DecidedFrom::Given => "given",
            DecidedFrom::Agreement => "agreement",
            DecidedFrom::Surname => "surname",
        }
    }
}

/// `core.gender.Verdict`: one decision about one name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub gender: Option<Gender>,
    pub method: Method,
    pub confidence: Option<Confidence>,
    pub decided_from: Option<DecidedFrom>,
}

impl Verdict {
    fn refused(method: Method) -> Verdict {
        Verdict {
            gender: None,
            method,
            confidence: None,
            decided_from: None,
        }
    }

    /// The four columns as `app.buyer_gender` stores them.
    pub fn texts(&self) -> [Option<&'static str>; 4] {
        [
            self.gender.map(Gender::as_str),
            Some(self.method.as_str()),
            self.confidence.map(Confidence::as_str),
            self.decided_from.map(DecidedFrom::as_str),
        ]
    }
}

/// Why this port gives no verdict: the embedded tables cannot be used.
/// The caller leaves the verdict to Python.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unported {
    Tables(String),
}

impl std::fmt::Display for Unported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unported::Tables(why) => write!(f, "the gender classifier is not ported: {why}"),
        }
    }
}

impl std::error::Error for Unported {}

// `_Roles.flags`, in Python's words.
const PATRONYMIC_FOUND: &str = "patronymic_found";
const SOLE_TRADER: &str = "sole_trader";
const ORGANISATION: &str = "organisation";
const NON_PERSON: &str = "non_person";
const CONTAINS_DIGITS: &str = "contains_digits";
const FEMALE_OVER_BARE_SURNAME: &str = "female_over_bare_surname";
const MULTIPLE_KNOWN_NAMES: &str = "multiple_known_names";
const GIVEN_BY_ELIMINATION: &str = "given_by_elimination";
const SINGLE_TOKEN: &str = "single_token";
const ROLE_UNRESOLVED: &str = "role_unresolved";

/// `_given_morphology`'s rule, of which `classify` reads one.
const ENDING_VOWEL_A_YA: &str = "ending_vowel_a_ya";

/// `_resolve_roles`'s answer: which token is the given name, which the
/// surname, the patronymic's gender, and what was noted on the way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Roles<'a> {
    pub given: Option<&'a str>,
    pub surname: Option<&'a str>,
    pub patronymic_gender: Option<Gender>,
    pub flags: Vec<&'static str>,
    /// The given token was recognised, not guessed.
    pub given_is_certain: bool,
}

/// `tuple.endswith` over a list of endings.
fn ends_with_any(token: &str, endings: &[String]) -> bool {
    endings.iter().any(|e| token.ends_with(e.as_str()))
}

/// `re.search("(e1|e2|…)$", token)`: an ending at the end, or before a
/// final newline.
fn regex_ends_with_any(token: &str, endings: &[String]) -> bool {
    ends_with_any(token, endings)
        || token
            .strip_suffix('\n')
            .is_some_and(|t| ends_with_any(t, endings))
}

/// The classifier over the embedded tables.
#[derive(Clone, Copy, Debug)]
pub struct Classifier {
    t: &'static Tables,
}

/// `core.gender.classify(full_name)` with the embedded tables.
pub fn classify(full_name: Option<&str>) -> Result<Verdict, Unported> {
    Ok(Classifier::embedded()?.classify(full_name))
}

impl Classifier {
    /// The classifier, or why it cannot be had: tables that do not parse,
    /// or that another `RULES_VERSION` wrote.
    pub fn embedded() -> Result<Classifier, Unported> {
        let t = tables::embedded().map_err(Unported::Tables)?;
        if t.rules_version != i64::from(RULES_VERSION) {
            return Err(Unported::Tables(format!(
                "the tables are for rules version {}, this copy for {RULES_VERSION}",
                t.rules_version
            )));
        }
        Ok(Classifier { t })
    }

    /// CPython's `str.lower()` and NFC, as this classifier applies them.
    pub fn text(&self) -> &'static text::Text {
        &self.t.text
    }

    fn has_cyrillic(&self, token: &str) -> bool {
        token.chars().any(|c| self.t.cyrillic.contains(c))
    }

    fn is_latin(&self, token: &str) -> bool {
        token.chars().any(|c| self.t.latin.contains(c)) && !self.has_cyrillic(token)
    }

    /// `_cyrillicise`.
    fn cyrillicise(&self, token: &str) -> String {
        token
            .chars()
            .map(|c| self.t.homoglyph.get(&c).copied().unwrap_or(c))
            .collect()
    }

    /// `core.gender.fold`: the folding map, then doubled letters collapsed.
    pub fn fold(&self, token: &str) -> String {
        let mut out = String::with_capacity(token.len());
        let mut last: Option<char> = None;
        for c in token.chars() {
            let mut own = [0u8; 4];
            let folded: &str = match self.t.fold.get(&c) {
                Some(to) => to,
                None => c.encode_utf8(&mut own),
            };
            for d in folded.chars() {
                if last != Some(d) {
                    out.push(d);
                    last = Some(d);
                }
            }
        }
        out
    }

    /// `_norm`: NFC, the zero widths dropped, NBSP a space, every run of
    /// whitespace one space, stripped.
    fn norm(&self, name: Option<&str>) -> String {
        let normal = self.t.text.nfc(name.unwrap_or(""));
        let mut out = String::with_capacity(normal.len());
        let mut in_space = false;
        for c in normal.chars() {
            if self.t.zero_width.contains(&c) {
                continue;
            }
            let c = if c == '\u{a0}' { ' ' } else { c };
            if py::isspace(c) {
                if !in_space {
                    out.push(' ');
                }
                in_space = true;
            } else {
                out.push(c);
                in_space = false;
            }
        }
        py::strip(&out).to_owned()
    }

    /// `_clean`: the punctuation stripped, then the dashes, then lowered.
    fn clean(&self, token: &str) -> String {
        let token = token.trim_matches(|c| self.t.punct.contains(&c));
        let token = token.trim_matches(['-', '\u{2013}', '\u{2014}']);
        self.t.text.lower(token)
    }

    /// `core.gender.tokenise`: the name as cleaned lowercase tokens.
    pub fn tokenise(&self, name: Option<&str>) -> Vec<String> {
        self.norm(name)
            .split(' ')
            .map(|t| self.clean(t))
            .filter(|t| !t.is_empty())
            .collect()
    }

    /// `_patronymic_gender`.
    fn patronymic_gender(&self, token: &str) -> Option<Gender> {
        if token.chars().count() < 5 {
            return None;
        }
        let (female, male) = if self.is_latin(token) {
            (
                &self.t.patronymic_female_latin,
                &self.t.patronymic_male_latin,
            )
        } else {
            (&self.t.patronymic_female, &self.t.patronymic_male)
        };
        if regex_ends_with_any(token, female) {
            Some(Gender::Female)
        } else if regex_ends_with_any(token, male) {
            Some(Gender::Male)
        } else {
            None
        }
    }

    fn named(&self, key: &str) -> bool {
        self.t.female.contains(key) || self.t.male.contains(key) || self.t.ambiguous.contains(key)
    }

    /// `_looks_like_surname`: negative evidence about the given name. A known
    /// given name never is, whatever its ending.
    fn looks_like_surname(&self, token: &str) -> bool {
        let key = self.fold(token);
        if self.named(&key) {
            return false;
        }
        if self.t.surnames.contains(&key) {
            return true;
        }
        if self.is_latin(token) {
            ends_with_any(token, &self.t.surname_shapes_latin)
        } else {
            ends_with_any(token, &self.t.surname_shapes)
        }
    }

    /// `_surname_gender`: a marked surname's gender; the male side an
    /// allow-list.
    fn surname_gender(&self, token: &str) -> Option<Gender> {
        if token.chars().count() < 4 || ends_with_any(token, &self.t.surname_invariant) {
            None
        } else if ends_with_any(token, &self.t.surname_female_marked) {
            Some(Gender::Female)
        } else if ends_with_any(token, &self.t.surname_male_marked) {
            Some(Gender::Male)
        } else {
            None
        }
    }

    /// `_given_morphology`: the gender a given name's shape says, and the
    /// rule that said it.
    fn given_morphology(&self, token: &str) -> (Option<Gender>, &'static str) {
        let key = self.fold(token);
        if self.t.ambiguous.contains(&key) {
            return (None, "unisex");
        }
        if self.t.male_vowel.contains(&key) {
            return (Some(Gender::Male), "exception_male_vowel");
        }
        if self.t.male_o.contains(&key) {
            return (Some(Gender::Male), "exception_male_o");
        }
        if self.t.female_consonant.contains(&key) {
            return (Some(Gender::Female), "exception_female_consonant");
        }
        let Some(last) = token.chars().next_back() else {
            return (None, "empty");
        };
        if self.t.vowel_female_endings.contains(&last) {
            (Some(Gender::Female), ENDING_VOWEL_A_YA)
        } else if self.t.ambiguous_endings.contains(&last) {
            (None, "ending_ambiguous")
        } else if self.t.consonants.contains(&last) {
            (Some(Gender::Male), "ending_consonant")
        } else {
            (None, "ending_unrecognised")
        }
    }

    /// `_lookup`: the dictionary's verdict, through the homoglyphs too.
    fn lookup(&self, token: &str) -> Option<Gender> {
        let key = self.fold(token);
        if self.t.ambiguous.contains(&key) {
            return None;
        }
        if self.t.female.contains(&key) {
            return Some(Gender::Female);
        }
        if self.t.male.contains(&key) {
            return Some(Gender::Male);
        }
        if self.is_latin(token) {
            let key = self.fold(&self.cyrillicise(token));
            if self.t.ambiguous.contains(&key) {
                return None;
            }
            if self.t.female.contains(&key) {
                return Some(Gender::Female);
            }
            if self.t.male.contains(&key) {
                return Some(Gender::Male);
            }
        }
        None
    }

    /// `_resolve_roles`'s `_known`.
    fn known(&self, token: &str) -> bool {
        self.named(&self.fold(token))
            || (self.is_latin(token) && self.named(&self.fold(&self.cyrillicise(token))))
    }

    /// `_resolve_roles`: which token is the given name. Position is never
    /// consulted.
    pub fn roles<'a>(&self, tokens: &'a [String]) -> Roles<'a> {
        let mut flags = Vec::new();
        let mut working: Vec<&'a str> = tokens.iter().map(String::as_str).collect();

        // 1. The patronymic, only on three tokens or more: the last found.
        let mut patronymic = None;
        if working.len() >= 3 {
            for i in (0..working.len()).rev() {
                if let Some(gender) = self.patronymic_gender(working[i]) {
                    patronymic = Some(gender);
                    working.remove(i);
                    flags.push(PATRONYMIC_FOUND);
                    break;
                }
            }
        }

        // 2. Tokens that are not names at all.
        let mut kept = Vec::with_capacity(working.len());
        for token in working {
            let key = self.fold(token);
            if self.t.sole_trader.contains(&key) {
                flags.push(SOLE_TRADER);
            } else if self.t.organisation.contains(&key) {
                flags.push(ORGANISATION);
            } else if self.t.non_person.contains(&key) {
                flags.push(NON_PERSON);
            } else if token.chars().any(|c| self.t.digit.contains(c)) {
                flags.push(CONTAINS_DIGITS);
            } else {
                kept.push(token);
            }
        }
        let working = kept;
        if working.is_empty() {
            return Roles {
                given: None,
                surname: None,
                patronymic_gender: patronymic,
                flags,
                given_is_certain: false,
            };
        }

        // 3. The given name: recognition, then shape, then a guess.
        let known: Vec<&'a str> = working.iter().copied().filter(|t| self.known(t)).collect();
        let mut given = None;
        let mut certain = false;
        if known.len() == 1 {
            given = Some(known[0]);
            certain = true;
        } else if known.len() > 1 {
            // A dict keyed by the token: each once, where it first stood.
            let mut genders: Vec<(&'a str, Option<Gender>)> = Vec::new();
            for &token in &known {
                if !genders.iter().any(|&(seen, _)| seen == token) {
                    genders.push((token, self.lookup(token)));
                }
            }
            let females: Vec<&'a str> = genders
                .iter()
                .filter(|&&(_, g)| g == Some(Gender::Female))
                .map(|&(t, _)| t)
                .collect();
            let any_male = genders.iter().any(|&(_, g)| g == Some(Gender::Male));
            if females.len() == 1 && any_male {
                given = Some(females[0]);
                certain = true;
                flags.push(FEMALE_OVER_BARE_SURNAME);
            } else {
                let non_surname: Vec<&'a str> = known
                    .iter()
                    .copied()
                    .filter(|t| !self.looks_like_surname(t))
                    .collect();
                if non_surname.len() == 1 {
                    given = Some(non_surname[0]);
                    certain = true;
                } else {
                    given = Some(known[0]);
                    flags.push(MULTIPLE_KNOWN_NAMES);
                }
            }
        } else {
            let candidates: Vec<&'a str> = working
                .iter()
                .copied()
                .filter(|t| !self.looks_like_surname(t))
                .collect();
            if candidates.len() == 1 {
                given = Some(candidates[0]);
                flags.push(GIVEN_BY_ELIMINATION);
            } else if working.len() == 1 {
                given = Some(working[0]);
                flags.push(SINGLE_TOKEN);
            } else {
                flags.push(ROLE_UNRESOLVED);
            }
        }
        let surname = given.and_then(|g| working.iter().copied().find(|&t| t != g));
        Roles {
            given,
            surname,
            patronymic_gender: patronymic,
            flags,
            given_is_certain: certain,
        }
    }

    /// The token as the rules read it: itself when it holds Cyrillic, its
    /// homoglyph rendering otherwise.
    fn probe(&self, token: &str) -> String {
        if self.has_cyrillic(token) {
            token.to_owned()
        } else {
            self.cyrillicise(token)
        }
    }

    /// `_surname_agrees`: false only when the surname is marked, and marked
    /// the other way.
    fn surname_agrees(&self, roles: &Roles<'_>, gender: Gender) -> bool {
        roles.surname.is_none_or(|surname| {
            self.surname_gender(&self.probe(surname))
                .is_none_or(|marked| marked == gender)
        })
    }

    /// `core.gender.classify`: the gender of a full name, or a refusal with
    /// `gender` None.
    pub fn classify(&self, full_name: Option<&str>) -> Verdict {
        let tokens = self.tokenise(full_name);
        if tokens.is_empty() {
            return Verdict::refused(Method::EmptyName);
        }
        let roles = self.roles(&tokens);

        // A company or a non-person row is refused before any name rule.
        if roles.flags.contains(&ORGANISATION) {
            return Verdict::refused(Method::Organisation);
        }
        if roles.flags.contains(&NON_PERSON) {
            return Verdict::refused(Method::NonPerson);
        }

        // L1 — the patronymic.
        if let Some(gender) = roles.patronymic_gender {
            return Verdict {
                gender: Some(gender),
                method: Method::Patronymic,
                confidence: Some(Confidence::Certain),
                decided_from: Some(DecidedFrom::Patronymic),
            };
        }

        if let Some(given) = roles.given {
            // L2 — the dictionary.
            if let Some(hit) = self.lookup(given) {
                return Verdict {
                    gender: Some(hit),
                    method: if self.is_latin(given) {
                        Method::DictionaryLatin
                    } else {
                        Method::Dictionary
                    },
                    confidence: Some(Confidence::High),
                    decided_from: Some(DecidedFrom::Given),
                };
            }

            // L3 — morphology, the male side gated.
            let (mut sex, rule) = self.given_morphology(&self.probe(given));
            if sex == Some(Gender::Male) {
                if self.looks_like_surname(given) || !self.surname_agrees(&roles, Gender::Male) {
                    sex = None;
                }
            } else if sex == Some(Gender::Female)
                && rule == ENDING_VOWEL_A_YA
                && !self.surname_agrees(&roles, Gender::Female)
            {
                sex = None;
            }
            if let Some(sex) = sex {
                return Verdict {
                    gender: Some(sex),
                    method: Method::GivenMorphology,
                    confidence: Some(if roles.given_is_certain {
                        Confidence::High
                    } else {
                        Confidence::Medium
                    }),
                    decided_from: Some(DecidedFrom::Given),
                };
            }
        }

        // L3b — no role, but every token that says something says female.
        if roles.given.is_none() && roles.flags.contains(&ROLE_UNRESOLVED) {
            let mut votes = HashSet::new();
            for token in &tokens {
                let probe = self.probe(token);
                let (sex, _) = self.given_morphology(&probe);
                if let Some(sex) = sex.or_else(|| self.surname_gender(&probe)) {
                    votes.insert(sex);
                }
            }
            if votes.len() == 1 && votes.contains(&Gender::Female) {
                return Verdict {
                    gender: Some(Gender::Female),
                    method: Method::RoleFreeAgreement,
                    confidence: Some(Confidence::Medium),
                    decided_from: Some(DecidedFrom::Agreement),
                };
            }
        }

        // L4 — the surname, only where it is a marked form.
        if let Some(surname) = roles.surname
            && let Some(sex) = self.surname_gender(&self.probe(surname))
        {
            return Verdict {
                gender: Some(sex),
                method: Method::SurnameMarking,
                confidence: Some(Confidence::Medium),
                decided_from: Some(DecidedFrom::Surname),
            };
        }

        // L5 — refuse, and say which kind of refusal it is.
        if roles.flags.contains(&ROLE_UNRESOLVED) || roles.flags.contains(&MULTIPLE_KNOWN_NAMES) {
            Verdict::refused(Method::RoleUnresolved)
        } else {
            Verdict::refused(Method::Unknown)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decided(name: &str) -> [Option<&'static str>; 4] {
        classify(Some(name))
            .expect("the tables are embedded")
            .texts()
    }

    #[test]
    fn the_embedded_tables_are_for_this_copys_rules() {
        let classifier = Classifier::embedded().expect("the embedded tables read");
        assert_eq!(classifier.t.rules_version, i64::from(RULES_VERSION));
    }

    #[test]
    fn a_patronymic_needs_three_tokens() {
        assert_eq!(decided("Шевченко Андрій Іванович")[1], Some("patronymic"));
        // Two tokens: -ович is a surname, and the given name decides.
        assert_eq!(
            decided("Олена Данилевич"),
            [Some("f"), Some("dictionary"), Some("high"), Some("given")]
        );
    }

    #[test]
    fn a_null_name_is_an_empty_one() {
        let classifier = Classifier::embedded().expect("the embedded tables read");
        assert_eq!(classifier.classify(None), classifier.classify(Some("")));
        assert_eq!(classifier.classify(None).method, Method::EmptyName);
    }

    #[test]
    fn whitespace_is_pythons_and_the_unit_separator_splits() {
        // U+001F is whitespace to Python and not to Rust's char.
        let classifier = Classifier::embedded().expect("the embedded tables read");
        assert_eq!(
            classifier.tokenise(Some("Олена\u{1f}Коваленко")),
            ["олена", "коваленко"]
        );
    }

    #[test]
    fn a_regex_ending_also_matches_before_a_final_newline() {
        let endings = vec!["вна".to_owned()];
        assert!(regex_ends_with_any("івна", &endings));
        assert!(regex_ends_with_any("івна\n", &endings));
        assert!(!regex_ends_with_any("івна\n\n", &endings));
        assert!(!ends_with_any("івна\n", &endings));
    }
}
