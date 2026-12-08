r"""The contract `ks_worker::py` (rust/crates/ks-worker/src/py.rs) is held to.

К2 step 5a: the Rust worker must never refuse a batch Python's writer writes,
so where a payload's text is read by CPython through Unicode — a digit
outside ASCII given to `float()`, `int()` or `Decimal()`, a name given to
`str.title()` — the worker reads it as CPython 3.14 does, from CPython's own
answers, exported here into `rust/contract/py.json`:

* the Unicode decimal digits (`str.isdecimal()`, each with its value), as
  the starts of their runs of ten: what `_PyUnicode_TransformDecimalAndSpace
  ToASCII` maps to ASCII before `float()` and `int()` read a text, and what
  `Decimal()` maps;
* the casing `str.title()` reads (`do_title` in `Objects/unicodeobject.c`):
  each character's full titlecase and lowercase where it is not the
  character itself, and the Cased and Case_Ignorable properties, which the
  title and the final sigma decide by. CPython exposes neither property, so
  each is read off `str.title()` and `str.lower()` themselves: a character
  is cased when a letter after it is lowercased by `title()`, and
  case-ignorable when the final-sigma rule looks through it;
* what `float()`, `int()`, `Decimal()` and `str.title()` answer for every
  text below;
* for К3's UTM parse (`ks_worker::utm`, `core/utm_classify.py`): what `re`
  matches `\w` and `\s` with in a `str` pattern, and each letter its
  patterns read without regard to case (`(?i:…)`), every one read off the
  engine itself over every code point; which characters `str.isdigit()`
  takes; and what `str.lower()` answers for every text below.

`rust/crates/ks-worker/tests/py_contract.rs` holds the Rust side to the file
(and `py.rs` embeds its tables), and `tests/unit/test_rust_py_contract.py`
holds the file to the interpreter. Every text is synthetic.

Regenerate (in the Python image CI uses, CPython 3.14):

    python tests/rust_py_contract.py
"""
from __future__ import annotations

import json
import pathlib
import re
import sys
import unicodedata
from decimal import Decimal
from typing import Any, Callable, Dict, List

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "py.json"

SIGMA = "Σ"


def _chars() -> List[str]:
    """Every code point a Rust `char` can be: all but the surrogates."""
    return [chr(c) for c in range(0x110000) if not 0xD800 <= c < 0xE000]


def _ranges(codes: List[int]) -> List[str]:
    """Sorted code points as inclusive runs, `FIRST-LAST` in hex."""
    runs: List[List[int]] = []
    for code in codes:
        if runs and runs[-1][1] == code - 1:
            runs[-1][1] = code
        else:
            runs.append([code, code])
    return [f"{first:04X}-{last:04X}" for first, last in runs]


def _decimal_runs(chars: List[str]) -> List[int]:
    """The first code point of each run of ten decimal digits, 0 to 9 in
    order: the value of a digit is its distance from its run's start."""
    starts: List[int] = []
    for c in chars:
        if c.isdecimal() and int(c) == 0:
            starts.append(ord(c))
    for start in starts:
        assert all(chr(start + n).isdecimal() and int(chr(start + n)) == n
                   for n in range(10)), hex(start)
    assert sum(c.isdecimal() for c in chars) == 10 * len(starts)
    return starts


def _cased(c: str) -> bool:
    """`_PyUnicode_IsCased`: `title()` lowercases the letter after a cased
    character, and titlecases the one after any other."""
    return (c + "a").title()[-1] == "a"


def _case_ignorable(c: str, cased: bool) -> bool:
    """`_PyUnicode_IsCaseIgnorable`, by the final sigma `lower()` decides
    (`handle_capital_sigma`): looking back from a capital sigma it passes
    over case-ignorable characters to the first cased one."""
    if cased:
        # Before it a space: final only when the look stops at the cased c.
        return (" " + c + SIGMA).lower()[-1] == "σ"
    # Before it a cased A: final when the look passes over c to the A.
    return ("A" + c + SIGMA).lower()[-1] == "ς"


def _casing(chars: List[str]) -> Dict[str, Any]:
    cased = [ord(c) for c in chars if _cased(c)]
    cased_set = set(cased)
    ignorable = [ord(c) for c in chars if _case_ignorable(c, ord(c) in cased_set)]
    # `CODE:MAPPING`, the code in hex and the mapping as CPython writes it.
    return {
        "cased": _ranges(cased),
        "case_ignorable": _ranges(ignorable),
        "lower": [f"{ord(c):04X}:{c.lower()}" for c in chars if c.lower() != c],
        "title": [f"{ord(c):04X}:{c.title()}" for c in chars if c.title() != c],
    }


# The letters `core/utm_classify.py`'s patterns match without regard to case:
# `(?i:UTM)` and the block's `(?i:utm_|_fb|ttp|fbclid|fbp|fbc)`. The
# underscore is among them because the engine is asked, not assumed: it is
# matched as itself, being no cased character.
IGNORECASE_LETTERS = "_bcdfilmptu"


def _regex(chars: List[str]) -> Dict[str, Any]:
    """The classes and the case-insensitive letters as `re` matches them in a
    `str` pattern, each found by the engine over one text of every code
    point, so no property table stands between the contract and `_sre`."""
    every = "".join(chars)
    word = [ord(c) for c in re.findall(r"\w", every)]
    space = [ord(c) for c in re.findall(r"\s", every)]
    # The port reads `\s*\w+` as two runs that cannot share a character.
    assert not set(word) & set(space), r"a character re reads as both \w and \s"
    return {
        "word": _ranges(word),
        "space": _ranges(space),
        "digit": _ranges([ord(c) for c in chars if c.isdigit()]),
        "ignorecase": {
            letter: [f"{ord(c):04X}" for c in re.findall(f"(?i:{letter})", every)]
            for letter in IGNORECASE_LETTERS
        },
    }


# Texts `str.lower()` is asked: the full mappings, the final sigma, and the
# characters outside ASCII that lowercase into it (the Kelvin sign, the dotted
# capital I), which the UTM classifier compares with ASCII names.
LOWER_TEXTS: List[str] = [
    "UTM_SOURCE", "Facebook", "TIKTOK", "tiKtok", "META.Aİ",
    "İSTANBUL", "ΟΔΟΣ", "ΣΑΣ σας", "AΣ", "AΣB", "AΣ.", "Σ", "ÁΣ",
    "ǅEMAL", "ẞ", "Ⅷ", "Ⓐⓐ", "ДОСТАВКА", "ҐЇЄІ", "\U00010400", "ΣΣ", "αΣΣα",
    "Sales_Manager_Ivan", "ＦＢＡＤＳ", "Ǆ", "ᾈ", "Iı", "",
]


# Texts each builtin is asked: the shapes `_PyUnicode_TransformDecimalAndSpace
# ToASCII` and `numeric_as_ascii` distinguish, in several scripts.
NUMBER_TEXTS: List[str] = [
    "12", " 12 ", "١٢", "١٢.5", "\xa0١", "１２",
    "१२", "১২০", "\U0001d7ce\U0001d7cf", "١_٢",
    "١__٢", "_١", "١_", "١ ٢", "١\xa0", "\xa0٢　",
    "-١", "+١", "٧e١", "٧E-١", "١.٢e٣",
    "½", "Ⅷ", "²", "1١", "١x", "x١", "١\x7f",
    "1\x7f", "\x7f1", "١\x00", "١​", "​١", "١ ",
    " ١ ", "١๑૧", "００７", "٠",
    "١٢٣٤٥٦٧٨٩٠",
    "๑_๒", "1_٢", "١_2", "١.٢_٣", "N١N", "NaN١",
    "١e", "e١", "١.", ".١", "١e1_0", "١_e5", "--١",
    "−١", "١٫٢", "١,٢", "༠༡", "\U000104a1",
    "\U0001e950\U0001e951", "߁߂", "᠑",
]
TITLE_TEXTS: List[str] = [
    "доставка курʼєром",
    "stra\xdfe", "ΣΑΣ σας", "ǆemal", "ﬁle", "ǅ",
    "İstanbul", "ⅷ", "áb", "Σ", "aΣ", "aΣb", "aΣ.", "aΣ ",
    "a'Σ", "a.Σ", "αΣ́", "αΣ́β", "ΟΔΟΣ",
    "пакування", "ґїє ҐЇЄ",
    "ᾀᾈ", "ŉn", "ẞẞ", "ևx", "ﬀﬃ", "ὐᾳ",
    "o'neil 2nd", "ʰa", "aʰb", "ͅa", "Ιͅ", "\U00010428\U00010400",
    "აბ ჳ", "ᏸᎠ", "Ⱟⱟ", "İ̇", "i̇",
    "ΣΣ", "αΣΣ", "αΣΣα", "a­Σ", "x‍Σ",
    "доставка_курʼєром",
    "Σασ σασ", "ABC def GHI", "ՆՇ", "Ⓐⓐ",
]


def _answer(call: Callable[[], Any]) -> Any:
    try:
        return call()
    except Exception as exc:  # the type is the contract
        return {"error": type(exc).__name__}


def _decimal(text: str) -> Any:
    def read() -> Any:
        number = Decimal(text)
        if number.is_nan():
            return "sNaN" if number.is_snan() else "NaN"
        if number.is_infinite():
            return "-Infinity" if number.is_signed() else "Infinity"
        sign, digits, exponent = number.as_tuple()
        return {"negative": bool(sign), "digits": "".join(map(str, digits)),
                "exponent": exponent}
    return _answer(read)


def render() -> str:
    chars = _chars()
    contract = {
        "about": "Generated by tests/rust_py_contract.py from CPython; regenerate with "
                 "`python tests/rust_py_contract.py` (CPython 3.14). Do not edit.",
        "python": ".".join(map(str, sys.version_info[:2])),
        "unicode_version": unicodedata.unidata_version,
        "decimal_runs": _decimal_runs(chars),
        **_casing(chars),
        "float_cases": [[t, _answer(lambda t=t: repr(float(t)))] for t in NUMBER_TEXTS],
        "int_cases": [[t, _answer(lambda t=t: str(int(t)))] for t in NUMBER_TEXTS],
        "decimal_cases": [[t, _decimal(t)] for t in NUMBER_TEXTS],
        "title_cases": [[t, t.title()] for t in TITLE_TEXTS],
        **_regex(chars),
        "lower_cases": [[t, t.lower()] for t in LOWER_TEXTS],
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
