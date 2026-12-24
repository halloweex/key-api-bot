//! What the load asks KeyCRM and the constants it asks with:
//! `contract/load.json`, recorded from the Python steps themselves by
//! `tests/rust_load_contract.py`. Nothing of it is written down again here.

use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::Duration;

use serde_json::Value;

/// The file, as built into this binary.
pub const LOAD_JSON: &str = include_str!("../../../../contract/load.json");

/// The contract built into this binary.
pub static LOAD: LazyLock<Load> = LazyLock::new(|| {
    // Read and held to Python by the contract test: a file that does not
    // read is a defect of the build.
    Load::read(LOAD_JSON).expect("contract/load.json is what the load asks")
});

/// `load.json`, read.
#[derive(Clone, Debug)]
pub struct Load {
    pub rules: Rules,
    pub questions: BTreeMap<String, Question>,
}

/// The constants of `core/keycrm.py` and `core/resilience.py`.
#[derive(Clone, Debug)]
pub struct Rules {
    pub base_url: String,
    pub base_url_env: String,
    pub key_env: String,
    /// httpx's `timeout`: how long a connection may take, and how long
    /// KeyCRM may say nothing.
    pub silence: Duration,
    pub idle_connections: usize,
    pub idle: Duration,
    pub attempts: u32,
    pub base_delay_s: f64,
    pub max_delay_s: f64,
    pub delay_factor: f64,
    pub jitter: f64,
    pub retry_after_max_s: f64,
    pub retry_after_default_s: f64,
    /// What a timeout asks to be waited, KeyCRM having said nothing.
    pub retry_after_timeout_s: f64,
    /// Failed requests in a row before the breaker opens.
    pub breaker_failures: u32,
    pub breaker_recovery: Duration,
    /// Trials beside the first in each `breaker_recovery` of a half-open one.
    pub breaker_trials: u32,
}

/// One question: a listing, or a record asked for by its id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Question {
    /// `order`, or `order/{id}`.
    pub endpoint: String,
    /// In the order they are sent. A value may hold `{start}` and `{end}`.
    pub params: Vec<(String, String)>,
    /// How many requests are in the air at once.
    pub at_once: usize,
    /// A listing's pages; None for a record.
    pub pages: Option<Pages>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pages {
    pub size: usize,
    /// The last page asked for. Full, it leaves the listing cut.
    pub cap: usize,
}

impl Load {
    /// The contract in `text`, or what in it is not as this module reads it.
    pub fn read(text: &str) -> Result<Load, String> {
        let json: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let questions = json["questions"].as_object().ok_or("no questions")?;
        Ok(Load {
            rules: Rules::read(&json["client"])?,
            questions: questions
                .iter()
                .map(|(name, question)| {
                    Question::read(question)
                        .map(|question| (name.clone(), question))
                        .ok_or(format!("{name} is not a question"))
                })
                .collect::<Result<_, _>>()?,
        })
    }
}

impl Rules {
    fn read(client: &Value) -> Result<Rules, String> {
        let text = |name: &str| {
            let value = client[name].as_str();
            value.map(str::to_owned).ok_or(format!("{name} is no text"))
        };
        let number = |name: &str| client[name].as_f64().ok_or(format!("{name} is no number"));
        let whole = |name: &str| {
            let value = client[name].as_u64().and_then(|n| u32::try_from(n).ok());
            value.ok_or(format!("{name} is no count"))
        };
        let time = |name: &str| {
            Duration::try_from_secs_f64(number(name)?).map_err(|e| format!("{name}: {e}"))
        };
        Ok(Rules {
            base_url: text("base_url")?,
            base_url_env: text("base_url_env")?,
            key_env: text("key_env")?,
            silence: time("timeout_s")?,
            idle_connections: whole("idle_connections")? as usize,
            idle: time("idle_s")?,
            attempts: whole("attempts")?,
            base_delay_s: number("base_delay_s")?,
            max_delay_s: number("max_delay_s")?,
            delay_factor: number("delay_factor")?,
            jitter: number("jitter")?,
            retry_after_max_s: number("retry_after_max_s")?,
            retry_after_default_s: number("retry_after_default_s")?,
            retry_after_timeout_s: number("retry_after_timeout_s")?,
            breaker_failures: whole("breaker_failures")?,
            breaker_recovery: time("breaker_recovery_s")?,
            breaker_trials: whole("breaker_trials")?,
        })
    }
}

impl Question {
    fn read(question: &Value) -> Option<Question> {
        let count = |name: &str| Some(question[name].as_u64()? as usize);
        let params = question["params"].as_array()?.iter();
        Some(Question {
            endpoint: question["endpoint"].as_str()?.to_owned(),
            params: params
                .map(|pair| Some((pair[0].as_str()?.to_owned(), pair[1].as_str()?.to_owned())))
                .collect::<Option<_>>()?,
            at_once: count("at_once")?,
            pages: match question.get("max_pages") {
                None => None,
                Some(_) => Some(Pages {
                    size: count("page_size")?,
                    cap: count("max_pages")?,
                }),
            },
        })
    }

    /// The request target, byte for byte what httpx sends: `at` is a
    /// listing's page or a record's id, `values` fill the parameters'
    /// `{…}`. A parameter left with one is a question half asked, and is
    /// not sent.
    pub fn target(&self, values: &[(&str, &str)], at: i64) -> Result<String, String> {
        let mut pairs = Vec::with_capacity(self.params.len() + 2);
        for (key, text) in &self.params {
            let text = values.iter().fold(text.clone(), |text, (name, value)| {
                text.replace(&format!("{{{name}}}"), value)
            });
            if text.contains('{') {
                return Err(format!("{}: {key} is not filled: {text}", self.endpoint));
            }
            pairs.push((key.clone(), text));
        }
        if let Some(pages) = self.pages {
            pairs.push(("limit".into(), pages.size.to_string()));
            pairs.push(("page".into(), at.to_string()));
        }
        let path = self.endpoint.replace("{id}", &at.to_string());
        Ok(match query(&pairs) {
            query if query.is_empty() => path,
            query => format!("{path}?{query}"),
        })
    }
}

/// `urllib.parse.urlencode`, which is what httpx writes a query with. It is
/// not the WHATWG form encoding: `~` stands as it is and `*` does not.
pub fn query(pairs: &[(String, String)]) -> String {
    let mut text = String::new();
    for (key, value) in pairs {
        if !text.is_empty() {
            text.push('&');
        }
        quote_plus(key, &mut text);
        text.push('=');
        quote_plus(value, &mut text);
    }
    text
}

fn quote_plus(part: &str, text: &mut String) {
    for byte in part.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => {
                text.push(char::from(byte));
            }
            b' ' => text.push('+'),
            _ => text.push_str(&format!("%{byte:02X}")),
        }
    }
}
