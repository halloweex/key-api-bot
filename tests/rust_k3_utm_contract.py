r"""The contract `ks_worker::utm` (rust/crates/ks-worker/src/utm.rs) is held to.

К3 step 1 (the plan, revision 4): the UTM parse moves to the Rust worker,
and what it writes for a comment must be what `core.utm_classify` writes,
byte for byte. Exported here into `rust/contract/utm.json`:

* `rule_version` and `verdict_columns`: the rules' name, which the verdict
  log writes beside every verdict, and the row's shape;
* `golden_cases`, `edge_cases` and `drawn_cases`: a comment, what
  `parse_utm_from_comment` returns for it — its pairs, in the dict's order —
  and the row `utm_columns` writes for it. The golden's comments
  (`tests/unit/test_utm_classify_golden.py`), every edge the four patterns
  and the steps between them turn on, and a seeded draw (`random_comments`)
  of tags, separators, section lines and characters `re` reads otherwise
  than Rust's `regex` would;
* `classify_cases`: a parse and what `classify_traffic` returns for it —
  the golden's, each rule's operands one at a time, and a seeded draw.

The Unicode the patterns read — `\w`, `\s`, the letters under `(?i:…)`,
`str.lower()`, `str.isdigit()` — is `contract/py.json`'s
(`tests/rust_py_contract.py`), which the port reads through `ks_worker::py`.

`rust/crates/ks-worker/tests/k3_utm_contract.rs` holds the port to the file
and `tests/unit/test_rust_k3_utm_contract.py` holds the file to the app. CI's
`k2` job asks both copies a larger draw (`tests/integration/
test_rust_k3_utm.py`). Every comment is synthetic: the repository is public.

Regenerate (in the Python image CI uses, CPython 3.14):

    python tests/rust_k3_utm_contract.py
"""
from __future__ import annotations

import json
import pathlib
import random
import sys
from typing import Any, Dict, List, Optional

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "utm.json"

RANDOM_SEED = 20261208
# The drawn comments the contract carries; CI's comparison draws
# RANDOM_COUNT more from the next seed.
CONTRACT_DRAW = 1500
RANDOM_COUNT = 50_000
CLASSIFY_DRAW = 600

# ─── the edges, by the step that turns on them ───────────────────────────────

EDGE_COMMENTS: List[Optional[str]] = [
    None, "", " ", "\n",
    # The block's prefix: case, its colon, nothing after it, inside a word.
    "UTM:", "UTM: ", "UTM:\n", "UTM:\n\n", "UTM:x", "UTM:utm_source:ig",
    "utm: utm_source: ig", "uTm: utm_source: ig", "UTM : utm_source: ig",
    "XUTM: utm_source: ig", "ＵTM: utm_source: ig", "UTΜ: utm_source: ig",
    "utm_source: ig\nUTM: ", "UTM:   \n  utm_source: ig", "UTM:\tutm_medium:\tcpc",
    # Where the block ends: a blank line, a capital line, the end.
    "UTM: utm_source: ig\nUTM: utm_medium: cpc",
    "UTM: utm_source: ig\nUtm_medium: cpc", "UTM: utm_source: ig\nUTM_MEDIUM: cpc",
    "UTM: utm_source: ig\nTTP: abc", "UTM: utm_source: ig\nTtp: abc",
    "UTM: utm_source: ig\nTtx: abc", "UTM: utm_source: ig\n_fbc: x",
    "UTM: utm_source: ig\nFBCLID: x", "UTM: utm_source: ig\nFbc: x",
    "UTM: utm_source: ig\nFbp: x", "UTM: utm_source: ig\nFbx: x",
    "UTM: utm_source: ig\nF", "UTM: utm_source: ig\nFb", "UTM: utm_source: ig\nFbp",
    "UTM: utm_source: ig\nДоставка: НП", "UTM: utm_source: ig\nЁлка: x",
    "UTM: utm_source: ig\nҐанок: x", "UTM: utm_source: ig\nІнфо: x",
    "UTM: utm_source: ig\nЇжа: x", "UTM: utm_source: ig\nЄдине: x",
    "UTM: utm_source: ig\nЯ", "UTM: utm_source: ig\nА", "UTM: utm_source: ig\nїжа: x",
    "UTM: utm_source: ig\nZ", "UTM: utm_source: ig\nz: y", "UTM: utm_source: ig\n1: y",
    "UTM: utm_source: ig\n\nutm_medium: cpc", "UTM: utm_source: ig\n \t\nutm_medium: cpc",
    "UTM: utm_source: ig\n\x1c\nutm_medium: cpc", "UTM: utm_source: ig\n\xa0\nutm_medium: cpc",
    "UTM: utm_source: ig\n\r\nutm_medium: cpc", "UTM: utm_source: ig\r\nDelivery: x",
    "UTM: utm_source: ig\n", "UTM: utm_source: ig\n\n", "UTM: utm_source: ig\nx\n",
    "UTM: utm_source: ig\n \n", "UTM: utm_source: ig \n",
    "UTM: utm_source: ig Delivery: x", "UTM: utm_source: ig\u0085utm_medium: cpc",
    "UTM: utm_source: ig  utm_medium: cpc",
    # The pairs: commas, the lookahead, empty values, what strip keeps.
    "UTM: utm_source: fb, utm_medium: paid", "UTM: utm_source: a, b, utm_medium: paid",
    "UTM: utm_source: a,b:c", "UTM: utm_source: a ,  utm_medium : paid",
    "UTM: utm_source: a,\nutm_medium: paid", "UTM: utm_source: a,\x1cutm_medium: paid",
    "UTM: utm_source:;utm_medium: cpc", "UTM: utm_source: ;utm_medium: cpc",
    "UTM: utm_source:\n; utm_medium: cpc", "UTM: utm_source:\n\nutm_medium: cpc",
    "UTM: utm_source: \t;utm_medium: cpc", "UTM: utm_source:\r;utm_medium: cpc",
    "UTM: utm_source: x.;", "UTM: utm_source: x .", "UTM: utm_source: ...",
    "UTM: utm_source: x,.,", "UTM: utm_source: .x", "UTM: utm_source: x\x1c.",
    "UTM: Utm_Source: IG", "UTM: UTM_SOURCE: ig; utm_source: fb",
    "UTM: fbp: 1; _fbp: 2", "UTM: FBC: x", "UTM: _FBP: x", "UTM: Fbclid: x",
    "UTM: ключ: значення; utm_source: ig", "UTM: k²: v", "UTM: k½: v", "UTM: Ⅷ: v",
    "UTM: áb: v", "UTM: a‍b: v", "UTM: a‿b: v", "UTM: a·b: v",
    "UTM: utm_term: крем для обличчя; utm_lang: uk",
    "UTM: utm_source: ig\tutm_medium: social", "UTM: foo: bar\nutm_source: ig",
    "UTM: utm_source: http://x.example/a:b?c=d; utm_medium: cpc",
    "UTM: :x; utm_source: ig", "UTM: utm_source::ig", "UTM: utm_source: ig;;;utm_medium: cpc",
    # Query strings: the boundary, the keys, the value's end.
    "https://shop.example/p?utm_source=fb&utm_medium=paid&utm_campaign=x",
    "?utm_source=fb;utm_medium=paid", "xutm_source=fb", "_utm_source=fb", "-utm_source=fb",
    "?_fbp=fb.1.2&_fbc=fb.1.3&ttp=t&fbclid=Iw", "fbp=1&fbc=2", "x_fbp=1", "__fbp=1",
    "utm_=x", "utm_source=", "utm_source= x", "utm_source=a b", "UTM_SOURCE=fb",
    "fbclid=Iw&fbclid=other", "utm_source=fb\x1cx", "utm_source=fb\xa0x", "utm_source=fb​x",
    "ttp=1", "ttpx=1", "fbclid=1", "fbcl=1", "fbclidx=1", "_fbpx=1", "utm_source²=x",
    "UTM: utm_source: ig\nlanding: https://x.example/?utm_medium=cpc",
    "UTM: utm_medium: social\nhttps://x.example/?utm_medium=cpc",
    "a=1&utm_source=fb.&utm_medium=cpc,", "утм_source=fb", "ﬁutm_source=fb",
    # Bare pairs, read only when nothing else was.
    "utm_source: ig; utm_medium: social", "Comment utm_source: ig", "utm_source:ig",
    "_fbp: fb.1, _fbc: fb.2", "fbp: x\nfbc: y\nttp: z", "xfbp: 1", "utm_source:\n",
    "utm_source: ig\r\n", "utm_source : ig", "Fbp: x", "_fbc: , fbclid: y",
    "fbclid: a, utm_x: b", "utm_source: a, b, c", "ttp:\x1cx", "utm_campaign:　x",
    # What the classifier is handed, through a comment.
    "UTM: utm_source: tiKtok", "UTM: utm_source: META.Aİ",
    "UTM: utm_source: google; utm_campaign: ²³", "UTM: utm_source: google; utm_campaign: ١٢٣",
    "UTM: utm_source: google; utm_campaign: Ⅻ", "UTM: utm_source: google; utm_campaign: ①",
    "UTM: utm_campaign: x\x1ctof\x1cy", "UTM: utm_source: fb ads",
    "UTM: utm_source: ΟΔΟΣ", "UTM: utm_campaign: SALES_MANAGER_x",
    "UTM: utm_source: FBADS; utm_medium: x", "UTM: utm_campaign: İtof",
    # Google's click ids (r3): bare pairs and the block read them, a query
    # string does not, their keys are case-sensitive and whole words.
    "gclid: Cj0", "gbraid: 0A", "wbraid: w1", "Gclid: Cj0", "GCLID: Cj0", "gclid=Cj0",
    "?gclid=Cj0&utm_source=fb", "xgclid: 1", "gclidx: 1", "_gclid: 1", "gclid:\n",
    "gclid: a, utm_medium: cpc", "utm_lang: uk\ngclid: Cj0", "fbc: fb.1.2\ngclid: Cj0",
    "fbclid: Iw\nwbraid: w1", "utm_source: ig\ngclid: Cj0",
    "referrer: https://x.example/?gclid=Cj0\nutm_source: fb\nutm_medium: paid",
    "UTM: utm_lang: uk; gclid: Cj0", "UTM: utm_source: ig\nGclid: x",
    "UTM: Gclid: x", "landing_page: https://x.example/?tw_source=google\ngbraid: 0A",
]


def golden_comments() -> List[str]:
    from tests.unit.test_utm_classify_golden import (
        PARSE_GOLDEN, PARSE_GOLDEN_FB_LABELS, PARSE_GOLDEN_GOOGLE_CLICKS)

    return [comment for comment, _, _ in (
        *PARSE_GOLDEN, *PARSE_GOLDEN_FB_LABELS, *PARSE_GOLDEN_GOOGLE_CLICKS)]


# ─── the draw ────────────────────────────────────────────────────────────────

_KEYS = [
    "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "utm_lang",
    "utm_id", "utm_", "UTM_SOURCE", "Utm_Medium", "utm_sourcé", "utm_sourcé",
    "fbclid", "FBCLID", "fbcl", "ttp", "TTP", "Ttp", "_fbp", "fbp", "Fbp", "FBP",
    "_fbc", "fbc", "Fbc", "_Fbc", "_fb", "fb", "foo", "ключ", "k²", "x½", "a‍b",
    "a‿b", "Ⅷ", "landing_page", "referrer", "_fbq", "ttpx",
]
_VALUES = [
    "fbads", "fb_ads", "FBADS_ua", "facebook", "Facebook", "fb", "paid", "cpc", "CPC",
    "paid_social", "sales", "tiktok", "TikTok", "google", "ig", "Instagram", "klaviyo",
    "email", "organic", "social", "referral", "product_sync", "sales_manager_x",
    "TOF | ss | broad", "x_mof_y", "bof", "retarget | dynamic", "| retarget", "12345",
    "١٢٣", "²³", "chatgpt.com", "META.Aİ", "tiKtok", "advantage+",
    "Spring Sale.", "x,", "a.b.", "...", " ", "", "http://x.example/a:b?c=d", "a, b",
    "a,b:c", "a, utm_medium: cpc", "fb.1.1700000000000.1234567890", "IwAR0madeUp",
    "ΟΔΟΣ", "Нова пошта", "крем", "a\x1cb", "a\x85b", "a\xa0b", "x&y", "x;y", "x\ty",
    "my-fb-page", "telegram channel", "insta_story", "qr", "ppc", "cpc_brand", "paid_x",
    "x ads",
]
_JOINTS = [": ", ":", ":  ", ":\n", " : ", "=", "= ", ":\t", ": \x1c", ":\r", "=\n"]
_SEPARATORS = [
    ";", "; ", ";\n", "\n", "\r\n", "\r", ", ", ",", " , ", "\n\n", "\n \n", "\n\x1c\n",
    "&", "?", " ", "\t", "\x1c", " ", "", "\x85", "\nDelivery: x\n",
]
_HEADS = [
    "UTM:", "UTM: ", "utm:", "Utm:\n", "uTm:  ", "UTM:\t", "UTM :", "XUTM: ",
    "UTM:\n\n", "", "\nUTM: ",
]
_LINES = [
    "Доставка: НП", "Delivery: Nova Poshta #23", "Коментар", "Інфо", "Їжа", "Єдине",
    "Ёлка", "Ґанок", "Передзвонити після 18:00", "Fbp: fb.1.2.3", "Fbc: fb.1.4",
    "Ttp: made-up", "UTM_x: 1", "_fbq: 2",
    "https://shop.example/p?utm_source=fb&utm_medium=paid&fbclid=Iw1",
    "?_fbp=fb.1.2&ttp=abc", "fbp=1", "fbc=", "x_fbp=1",
    "landing_page: https://shop.example/x?utm_campaign=Spring&utm_content=a",
    "referrer: https://l.instagram.example/", "utm_source: ig", "", "  ",
]
_CHARS = [
    "\x1c", "\x1f", "\x85", "\xa0", " ", " ", "　", "​", "́",
    "‍", "‿", "½", "²", "Ⅷ", "K", "İ", "ı", "Σ", "Ё", "Ґ",
    "Є", "І", "Ї", "Я", "А", "Z", "a", "_", "-", "|", ".", ",", ";", "&", "?", "/", "#",
    "'", '"', "\U0001f600", "Ｕ", "\t", "\r", " ", "\n", ":", "=",
]


def _pair(rng: random.Random) -> str:
    return rng.choice(_KEYS) + rng.choice(_JOINTS) + rng.choice(_VALUES)


def random_comments(seed: int = RANDOM_SEED, count: int = RANDOM_COUNT) -> List[Optional[str]]:
    """`count` comments drawn from `seed`: a "UTM:" block of pairs between
    section lines; tags, lines and odd characters in any order; or fragments
    of all of them. Now and then None."""
    rng = random.Random(seed)
    pool = _KEYS + _VALUES + _JOINTS + _SEPARATORS + _HEADS + _CHARS
    comments: List[Optional[str]] = []
    for _ in range(count):
        shape = rng.random()
        if shape < 0.02:
            comments.append(None)
            continue
        parts: List[str] = []
        if shape < 0.45:
            if rng.random() < 0.4:
                parts.append(rng.choice(_LINES) + rng.choice(["\n", " ", ""]))
            parts.append(rng.choice(_HEADS))
            for _ in range(rng.randint(0, 5)):
                parts += [_pair(rng), rng.choice(_SEPARATORS)]
            if rng.random() < 0.5:
                parts.append(rng.choice(["\n", "\n\n", "\r\n", " "]) + rng.choice(_LINES))
        elif shape < 0.75:
            for _ in range(rng.randint(1, 6)):
                kind = rng.random()
                if kind < 0.35:
                    parts.append(_pair(rng))
                elif kind < 0.6:
                    parts.append(rng.choice(_LINES))
                elif kind < 0.8:
                    parts.append(rng.choice(_SEPARATORS))
                else:
                    parts.append(rng.choice(_CHARS))
        else:
            parts = [rng.choice(pool) for _ in range(rng.randint(1, 14))]
        comments.append("".join(parts))
    return comments


# ─── the classifier, one operand at a time ───────────────────────────────────

CLASSIFY_EDGES: List[Dict[str, str]] = [
    {"utm_campaign": "SALES_MANAGER_x"}, {"utm_source": "KLAVIYO"}, {"utm_medium": "EMAIL"},
    {"utm_source": "fbadsx"}, {"utm_source": "fb_adsx"}, {"utm_source": "fbsales"},
    {"utm_source": "salesfb"}, {"utm_medium": "fbads_x"}, {"utm_medium": "facebook_ads_x"},
    {"utm_medium": "fbsales"}, {"utm_medium": "salescpcfb"}, {"utm_medium": "cpcfb"},
    {"utm_campaign": "FBADS_x"}, {"utm_content": "x_Facebook_UA_y"},
    {"utm_source": "x_advantage"}, {"utm_campaign": "Advantage+"},
    {"utm_source": "adventage"}, {"utm_campaign": "x adventage"},
    {"utm_source": "fb", "utm_medium": "sales"},
    {"utm_source": "facebook", "utm_medium": "paid_social"},
    {"utm_campaign": "tof"}, {"utm_campaign": "x mof"}, {"utm_campaign": "bof_y"},
    {"utm_campaign": "a|tof|b"}, {"utm_campaign": "tofu"}, {"utm_campaign": "xtof"},
    {"utm_campaign": "tof\n"}, {"utm_campaign": "tof\nx"}, {"utm_campaign": "\x1cmof"},
    {"utm_campaign": "a | ss | b"}, {"utm_campaign": "| retarget"},
    {"utm_campaign": "x | dynamic"}, {"utm_campaign": "|ss|"},
    {"utm_campaign": "tof", "utm_source": "fbx"},
    {"utm_campaign": "tof", "utm_source": "my facebook"},
    {"utm_source": "tiktok", "utm_medium": "cpc"},
    {"utm_source": "google", "utm_medium": "cpc_x"}, {"utm_source": "google", "utm_campaign": "123"},
    {"utm_source": "google", "utm_campaign": "12a"}, {"utm_source": "google", "utm_campaign": "²"},
    {"utm_source": "google", "utm_medium": "product_sync"},
    {"utm_source": "IG"}, {"utm_source": "Instagram"},
    {"utm_source": "facebook", "utm_medium": "organic"},
    {"utm_source": "tiktok", "utm_medium": "social"}, {"utm_source": "tiktok"},
    {"utm_source": "chatgpt.com"}, {"utm_source": "openai", "utm_medium": "ppc"},
    {"utm_source": "perplexity", "utm_medium": "paid_x"}, {"utm_source": "claude.ai"},
    {"utm_source": "gemini"}, {"utm_source": "copilot"}, {"utm_source": "meta.ai"},
    {"utm_source": "you.com"}, {"utm_source": "my-fb-page"}, {"utm_source": "tt_x"},
    {"utm_source": "ttads"}, {"utm_source": "x google"}, {"utm_source": "insta"},
    {"utm_source": "telegram-channel"}, {"utm_source": "qr"}, {"utm_medium": "ppc"},
    {"utm_medium": "cpc2"}, {"utm_medium": "paidx"},
    {"utm_medium": "referral", "utm_source": "blog"},
    {"utm_medium": "banner", "utm_source": "site"}, {"utm_source": "fb x"},
    {"utm_source": "fb\x1cx"}, {"utm_source": "İg"}, {"utm_source": "tiKtok"},
    {"_fbc": "x", "ttp": "y"}, {"fbclid": "x"}, {"_fbp": "x"}, {"ttp": "x"},
    {"foo": "bar"}, {"utm_term": "x"}, {"utm_source": "", "fbclid": ""},
    {"gclid": "x"}, {"gbraid": "x"}, {"wbraid": "x"}, {"gclid": ""},
    {"gclid": "x", "_fbc": "y"}, {"fbclid": "y", "wbraid": "x"},
    {"utm_campaign": "tof", "gclid": "x"}, {"utm_campaign": "x", "gclid": "x"},
    {"utm_source": "ig", "gclid": "x"}, {"utm_medium": "banner", "gbraid": "x"},
    {"utm_lang": "uk", "gclid": "x"}, {"gclid_x": "x"}, {"Gclid": "x"},
]

_CLASSIFY_SOURCES = [
    "", "fb", "facebook", "Facebook", "fbads_x", "fb_ads", "tiktok", "google", "ig",
    "instagram", "klaviyo", "email", "chatgpt.com", "meta.ai", "x_advantage", "qr",
    "my-fb", "tt-x", "telegram", "insta", "salesfb", "tiKtok", "ΟΔΟΣ",
]
_CLASSIFY_MEDIUMS = [
    "", "paid", "cpc", "cpc_x", "ppc", "paid_social", "sales", "social", "organic",
    "referral", "email", "product_sync", "fbsales", "facebook_ads", "banner",
]
_CLASSIFY_CAMPAIGNS = [
    "", "sales_manager_x", "tof", "x_mof", "bof y", "a | ss | b", "x | retarget", "123",
    "²", "fbads_x", "advantage", "Spring", "tofu",
]
_CLASSIFY_CONTENTS = ["", "facebook_ua", "x"]
_COOKIES = ["_fbc", "_fbp", "ttp", "fbclid"]


def random_classifications(seed: int = RANDOM_SEED, count: int = CLASSIFY_DRAW) -> List[Dict[str, str]]:
    """`count` parses drawn from `seed`: each tag present or not, from values
    every rule reads, and each cookie present or not."""
    rng = random.Random(seed)
    drawn: List[Dict[str, str]] = []
    for _ in range(count):
        parsed: Dict[str, str] = {}
        for key, values in (("utm_source", _CLASSIFY_SOURCES), ("utm_medium", _CLASSIFY_MEDIUMS),
                            ("utm_campaign", _CLASSIFY_CAMPAIGNS),
                            ("utm_content", _CLASSIFY_CONTENTS)):
            if rng.random() < 0.6:
                parsed[key] = rng.choice(values)
        for cookie in _COOKIES:
            if rng.random() < 0.2:
                parsed[cookie] = "x"
        drawn.append(parsed)
    return drawn


# ─── the file ────────────────────────────────────────────────────────────────

def _parse_case(comment: Optional[str]) -> List[Any]:
    from core.utm_classify import parse_utm_from_comment, utm_columns

    parsed = parse_utm_from_comment(comment or "")
    return [comment, [[k, v] for k, v in parsed.items()], list(utm_columns(comment))]


def _classify_case(parsed: Dict[str, str]) -> List[Any]:
    from core.utm_classify import classify_traffic

    return [[[k, v] for k, v in parsed.items()], list(classify_traffic(parsed))]


def render() -> str:
    from core.utm_classify import RULE_VERSION, UTM_VERDICT_COLUMNS
    from tests.unit.test_utm_classify_golden import (
        CLASSIFY_GOLDEN, CLASSIFY_GOLDEN_GOOGLE_CLICKS)

    contract = {
        "about": "Generated by tests/rust_k3_utm_contract.py from core/utm_classify.py; "
                 "regenerate with `python tests/rust_k3_utm_contract.py` (CPython 3.14). "
                 "Do not edit. A case is [comment, [[key, value], ...], row].",
        "python": ".".join(map(str, sys.version_info[:2])),
        "rule_version": RULE_VERSION,
        "verdict_columns": list(UTM_VERDICT_COLUMNS),
        "golden_cases": [_parse_case(c) for c in golden_comments()],
        "edge_cases": [_parse_case(c) for c in EDGE_COMMENTS],
        "drawn_cases": [_parse_case(c) for c in random_comments(RANDOM_SEED, CONTRACT_DRAW)],
        "classify_cases": [
            _classify_case(parsed) for parsed in (
                *(utm_data for utm_data, _ in (*CLASSIFY_GOLDEN, *CLASSIFY_GOLDEN_GOOGLE_CLICKS)),
                *CLASSIFY_EDGES,
                *random_classifications(),
            )
        ],
    }
    return _dump(contract)


def _dump(contract: Dict[str, Any]) -> str:
    """The contract as JSON, each case on a line of its own, so the file stays
    a few hundred kilobytes and a change to one case is a one-line diff."""
    lines = ["{"]
    for at, (key, value) in enumerate(contract.items()):
        comma = "," if at < len(contract) - 1 else ""
        if key.endswith("_cases"):
            lines.append(f" {json.dumps(key)}: [")
            lines += [f"  {json.dumps(case, ensure_ascii=False)}"
                      f"{',' if n < len(value) - 1 else ''}" for n, case in enumerate(value)]
            lines.append(f" ]{comma}")
        else:
            lines.append(f" {json.dumps(key)}: {json.dumps(value, ensure_ascii=False)}{comma}")
    return "\n".join(lines + ["}"]) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
