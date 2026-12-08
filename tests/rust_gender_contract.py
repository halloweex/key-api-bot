"""The gender classifier's Rust copy (rust/crates/ks-worker/src/gender.rs) and
what holds it to `core/gender.py`.

The owner's decision of 2026-12-05: `core.gender.classify` ported to Rust, so
the buyers' live write can decide each verdict in its own transaction, as
Python's does. Python's hourly derivation (`derive_gender_pg`) keeps the Python
copy, so there are two copies of the rules, and this module is what keeps them
one. It writes two files:

* `rust/contract/gender_tables.json` — everything the Rust copy reads at run
  time, embedded in the worker at build: the name tables as `core.gender`
  folds them at import (the sets, not the source blocks, so the set algebra
  stays Python's), its maps, suffixes and character classes, and what CPython
  3.14 itself does to the text on the way — `str.lower()` (its mapping and
  the two properties the final sigma reads), `unicodedata.normalize('NFC')`
  (combining classes, canonical decompositions, the pairs it composes) and
  `re`'s `\\d` — measured from the interpreter, never from a Rust crate: the
  `unicode-normalization` in Cargo.lock is Unicode 18, Python 3.14's database
  16.0.0, and Rust's own `char::to_lowercase` follows the toolchain's version.
* `rust/contract/gender.json` — the contract the Rust tests hold the copy to:
  synthetic names with Python's tokens, roles and verdict for each, every
  layer and branch and every dictionary entry among them; CPython's answers
  for `NFC` and `lower()` on the inputs that test those tables; Python's
  `\\s`, `[A-Za-z]` and Cyrillic classes; the values a verdict can carry; and
  the digest of `core/gender.py`'s code, which the Rust copy pins.

`tests/unit/test_rust_gender_contract.py` fails the day either file is not
what Python answers, and the day the cases stop reaching every line of the
classifier. `cargo test -p ks-worker` then fails until the Rust copy follows,
and the K2 job runs `random_names` through both copies
(`tests/integration/test_rust_gender.py`).

Every name is synthetic or a dictionary entry: the repository is public.

Regenerate (Python 3.14 with requirements-dev.lock, as CI runs it):

    python tests/rust_gender_contract.py
"""
from __future__ import annotations

import ast
import hashlib
import json
import pathlib
import random
import re
import sys
import unicodedata
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = pathlib.Path(__file__).resolve().parent.parent
TABLES_PATH = ROOT / "rust" / "contract" / "gender_tables.json"
PATH = ROOT / "rust" / "contract" / "gender.json"

# The separator that keeps a batch of one-character questions apart: NUL is
# a starter that composes with nothing, has no case, and is not ignorable, so
# a string of them answers each question as if it were asked alone.
SEP = "\x00"
SIGMA = "Σ"
FINAL_SIGMA = "ς"
# The seed of the comparison the K2 job runs, and how many names it draws.
RANDOM_SEED = 20261205
RANDOM_COUNT = 200_000


def _gender():
    from core import gender

    return gender


def _data():
    from core import gender_data

    return gender_data


# ── CPython's text, measured ─────────────────────────────────────────────────

def _scalars() -> List[int]:
    """Every code point a Rust `char` can hold: all but the surrogates, which
    Postgres TEXT, serde_json and a Rust `str` all refuse."""
    return [cp for cp in range(sys.maxunicode + 1) if not 0xD800 <= cp <= 0xDFFF]


def _ranges(cps: Iterable[int]) -> List[List[int]]:
    out: List[List[int]] = []
    for cp in sorted(set(cps)):
        if out and out[-1][1] == cp - 1:
            out[-1][1] = cp
        else:
            out.append([cp, cp])
    return out


def _class_of(pattern: "re.Pattern[str]") -> List[List[int]]:
    """Every scalar a one-character pattern matches, as `.search` reads it."""
    text = "".join(map(chr, _scalars()))
    found = pattern.findall(text)
    assert all(len(c) == 1 for c in found), pattern.pattern
    return _ranges(ord(c) for c in found)


def _lowered(segments: Sequence[str]) -> List[str]:
    out = SEP.join(segments).lower().split(SEP)
    assert len(out) == len(segments)
    return out


def _blocks(skip: Iterable[int] = (), size: int = 1 << 14) -> Iterable[List[str]]:
    """Every scalar but `skip`, as characters, a block at a time."""
    skipped = set(skip)
    chars = [chr(cp) for cp in _scalars() if cp not in skipped]
    for start in range(0, len(chars), size):
        yield chars[start:start + size]


def _lower_table() -> List[List[Any]]:
    """`str.lower()` one character at a time, where it changes the character.
    CPython maps each character alone (`_PyUnicode_ToLowerFull`) except the
    capital sigma, whose context the two sets below decide."""
    table: List[List[Any]] = []
    for block in _blocks(skip=(0, ord(SIGMA))):
        table.extend([ord(c), [ord(x) for x in low]]
                     for c, low in zip(block, _lowered(block)) if low != c)
    for cp, low in table:
        assert chr(cp).lower() == "".join(map(chr, low)), hex(cp)
    assert SEP.lower() == SEP
    return table


def _sigma_tables() -> Tuple[List[List[int]], List[List[int]]]:
    """What `str.lower()` reads around a capital sigma: Case_Ignorable, and
    Cased for the characters that are not ignorable — the only ones its scan
    stops at. Measured from `lower()` itself (`handle_capital_sigma`):

    * `x + Σ` ends final exactly when `x` is cased and not ignorable;
    * `A + x + Σ` ends final when `x` is ignorable or cased;
    * `A + Σ + x` keeps the sigma final when `x` is ignorable or not cased,
      which checks the other two.
    """
    ignorable, cased = [], []
    for block in _blocks(skip=(0,)):
        alone = [s[-1] == FINAL_SIGMA for s in _lowered([c + SIGMA for c in block])]
        after = [s[-1] == FINAL_SIGMA for s in _lowered(["A" + c + SIGMA for c in block])]
        before = [s[1] == FINAL_SIGMA for s in _lowered(["A" + SIGMA + c for c in block])]
        for c, a, f, b in zip(block, alone, after, before):
            is_ignorable = f and not a
            assert b == (is_ignorable or not a), hex(ord(c))
            if is_ignorable:
                ignorable.append(ord(c))
            if a:
                cased.append(ord(c))
    # NUL, which separated the questions above, asked alone.
    assert (SEP + SIGMA).lower()[-1] != FINAL_SIGMA
    assert ("A" + SEP + SIGMA).lower()[-1] != FINAL_SIGMA
    return _ranges(ignorable), _ranges(cased)


# Hangul syllables are arithmetic. CPython's `nfd_nfkd` and `nfc_nfkc` take
# them apart and put them together by range before they read any table, and
# so does text.rs (`S_BASE`, `L_BASE`, …). What `unicodedata.decomposition()`
# says of them is a patch release's choice: nothing on 3.14.2, the jamo on
# 3.14.10. This contract's first CI run found it, its tables 11 172
# decompositions and 399 pairs longer than on the laptop while NFC answered
# alike. So the syllables stay out of the measured tables, which come out the
# same on every 3.14 patch, and their arithmetic is held to the interpreter's
# own NFD and NFC instead, every syllable, on every run.
HANGUL_S_BASE = 0xAC00
HANGUL_L_BASE, HANGUL_V_BASE, HANGUL_T_BASE = 0x1100, 0x1161, 0x11A7
HANGUL_L_COUNT, HANGUL_V_COUNT, HANGUL_T_COUNT = 19, 21, 28
HANGUL_N_COUNT = HANGUL_V_COUNT * HANGUL_T_COUNT
HANGUL_SYLLABLES = range(HANGUL_S_BASE, HANGUL_S_BASE + HANGUL_L_COUNT * HANGUL_N_COUNT)
# The contract's own Hangul questions, which keep text.rs's arithmetic pinned:
# syllables composed from jamo (without and with a final, the last syllable),
# jamo that must not compose (an archaic vowel or initial, the finals' base
# U+11A7 and the one past the last), a syllable and a final, a syllable and a
# vowel, a mark between initial and vowel, syllables alone, and two initials.
HANGUL_NFC_INPUTS = (
    "가", "각", "힣", "ᄀᅶ",
    "ᄓᅡ", "가ᆧ", "가ᇃ", "각",
    "가ᅡ", "ᄀ́ᅡ", "힣", "가", "ᄀ가",
)


def _hangul_jamo(cp: int) -> str:
    """A syllable's jamo by Unicode's arithmetic (§3.12, Conjoining Jamo
    Behavior), which is CPython's."""
    index = cp - HANGUL_S_BASE
    jamo = [HANGUL_L_BASE + index // HANGUL_N_COUNT,
            HANGUL_V_BASE + index % HANGUL_N_COUNT // HANGUL_T_COUNT]
    if index % HANGUL_T_COUNT:
        jamo.append(HANGUL_T_BASE + index % HANGUL_T_COUNT)
    return "".join(map(chr, jamo))


def _nfc_tables() -> Dict[str, Any]:
    """`unicodedata.normalize('NFC')`'s data: the canonical combining class
    of every scalar that has one, every canonical decomposition one level
    deep but the Hangul syllables' (arithmetic, above), and the pairs NFC
    composes — those whose composite survives NFC, which is exactly
    `makeunicodedata.py`'s rule (two characters, a starter first, not
    excluded). Checked on the way: what the Rust tests read off the table,
    that a character it does not decompose is its own NFC."""
    ccc: List[List[int]] = []
    decomposition: List[List[Any]] = []
    composition: List[List[int]] = []
    for cp in _scalars():
        c = chr(cp)
        k = unicodedata.combining(c)
        if k:
            if ccc and ccc[-1][1] == cp - 1 and ccc[-1][2] == k:
                ccc[-1][1] = cp
            else:
                ccc.append([cp, cp, k])
        if cp in HANGUL_SYLLABLES:
            jamo = _hangul_jamo(cp)
            assert unicodedata.normalize("NFD", c) == jamo, hex(cp)
            assert unicodedata.normalize("NFC", jamo) == c, hex(cp)
            continue
        d = unicodedata.decomposition(c)
        if d and not d.startswith("<"):
            parts = [int(x, 16) for x in d.split()]
            decomposition.append([cp, parts])
            if len(parts) == 2 and unicodedata.normalize("NFC", c) == c:
                assert unicodedata.combining(chr(parts[0])) == 0, hex(cp)
                composition.append([parts[0], parts[1], cp])
    # NUL between the questions: a starter that composes with nothing, so
    # each character is asked alone.
    for block in _blocks(skip={cp for cp, _ in decomposition} | {0}):
        joined = SEP.join(block)
        assert unicodedata.normalize("NFC", joined) == joined, [
            hex(ord(c)) for c in block if unicodedata.normalize("NFC", c) != c][:20]
    return {"ccc": ccc, "decomposition": decomposition, "composition": composition}


# ── the tables, as core.gender holds them ────────────────────────────────────

# `(a|b|c)$`: literal alternatives at the end, the only shape the port reads.
_ALTERNATION = re.compile(r"\(([^()|\\]+(?:\|[^()|\\]+)*)\)\$")


def _alternatives(pattern: "re.Pattern[str]") -> List[str]:
    match = _ALTERNATION.fullmatch(pattern.pattern)
    assert match and pattern.flags == re.UNICODE, (
        f"{pattern.pattern!r} is no longer a list of endings: port it by hand")
    alternatives = match.group(1).split("|")
    assert all(re.escape(a) == a for a in alternatives), pattern.pattern
    return alternatives


def _chars(values: Iterable[str]) -> List[str]:
    out = list(values)
    assert all(len(v) == 1 for v in out), out
    return out


def tables() -> Dict[str, Any]:
    """Everything the Rust copy reads at run time."""
    G, D = _gender(), _data()
    assert all(v is None for v in G._ZERO_WIDTH.values())
    assert all(len(v) == 1 for v in G._HOMOGLYPH.values())
    nfc = _nfc_tables()
    ignorable, cased = _sigma_tables()
    return {
        "about": "Generated by tests/rust_gender_contract.py from core/gender.py, "
                 "core/gender_data.py and CPython itself; regenerate with "
                 "`python tests/rust_gender_contract.py`. Do not edit.",
        "rules_version": G.RULES_VERSION,
        "unicode_version": unicodedata.unidata_version,
        # Normalisation, tokens and folding.
        "zero_width": sorted(G._ZERO_WIDTH),
        "punct": [ord(c) for c in G._PUNCT],
        "fold": sorted([cp, to] for cp, to in G._FOLD.items()),
        "homoglyph": sorted([cp, ord(to)] for cp, to in G._HOMOGLYPH.items()),
        # The folded sets, after `core.gender`'s own algebra.
        "female": sorted(G._FEMALE),
        "male": sorted(G._MALE),
        "male_vowel": sorted(G._MALE_VOWEL),
        "male_o": sorted(G._MALE_O),
        "female_consonant": sorted(G._FEMALE_CONS),
        "ambiguous": sorted(G._AMBIGUOUS),
        "organisation": sorted(G._ORG),
        "non_person": sorted(G._NON_PERSON),
        "sole_trader": sorted(G._SOLE_TRADER),
        "surnames": sorted(G._SURNAMES),
        # Endings.
        "vowel_female_endings": _chars(G._VOWEL_FEMALE_ENDINGS),
        "ambiguous_endings": _chars(G._AMBIGUOUS_ENDINGS),
        "consonants": sorted(_chars(G._CONSONANTS)),
        "patronymic_female": _alternatives(G._PATRONYMIC_F),
        "patronymic_male": _alternatives(G._PATRONYMIC_M),
        "patronymic_female_latin": _alternatives(G._PATRONYMIC_F_LAT),
        "patronymic_male_latin": _alternatives(G._PATRONYMIC_M_LAT),
        "surname_shapes": list(D.SURNAME_SHAPES),
        "surname_shapes_latin": list(D.SURNAME_SHAPES_LATIN),
        "surname_female_marked": list(D.SURNAME_FEMALE_MARKED),
        "surname_male_marked": list(D.SURNAME_MALE_MARKED),
        "surname_invariant": list(D.SURNAME_INVARIANT),
        # `core.gender`'s character classes, every scalar each matches.
        "cyrillic": _class_of(G._CYRILLIC),
        "latin": _class_of(G._LATIN),
        "digit": _class_of(G._DIGIT),
        # CPython's `str.lower()`.
        "lower": _lower_table(),
        "case_ignorable": ignorable,
        "cased": cased,
        # CPython's `unicodedata.normalize('NFC')`.
        **nfc,
    }


# ── the code the Rust copy follows ───────────────────────────────────────────

def logic_digest() -> str:
    """sha256 of `core/gender.py`'s code: its syntax tree without docstrings,
    so a comment or a docstring moves nothing and any change to what runs
    does. The Rust copy pins this value (`PORTED_FROM`): a change here fails
    `cargo test` until somebody ports it and moves the pin."""
    G = _gender()
    tree = ast.parse(pathlib.Path(G.__file__).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = node.body
            if (body and isinstance(body[0], ast.Expr)
                    and isinstance(body[0].value, ast.Constant)
                    and isinstance(body[0].value.value, str)):
                node.body = body[1:] or [ast.Pass()]
    return hashlib.sha256(ast.dump(tree).encode("utf-8")).hexdigest()


def verdict_values() -> Dict[str, List[str]]:
    """Every method and every role a verdict of `classify` can carry, read
    from the calls that build one."""
    G = _gender()
    tree = ast.parse(pathlib.Path(G.__file__).read_text(encoding="utf-8"))
    classify = next(node for node in tree.body
                    if isinstance(node, ast.FunctionDef) and node.name == "classify")
    assigned: Dict[str, List[str]] = {}
    for node in ast.walk(classify):
        if isinstance(node, ast.Assign) and len(node.targets) == 1 \
                and isinstance(node.targets[0], ast.Name):
            assigned.setdefault(node.targets[0].id, []).extend(
                c.value for c in ast.walk(node.value)
                if isinstance(c, ast.Constant) and isinstance(c.value, str))
    methods, roles = set(), set()
    for node in ast.walk(classify):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Verdict":
            method, role = node.args[1], node.args[3]
            if isinstance(method, ast.Constant):
                methods.add(method.value)
            else:
                assert isinstance(method, ast.Name), ast.dump(method)
                methods.update(assigned[method.id])
            if isinstance(role, ast.Constant) and role.value is not None:
                roles.add(role.value)
    return {"methods": sorted(methods), "decided_from": sorted(roles)}


# ── the cases ────────────────────────────────────────────────────────────────

# Hand-written, one or more per branch of core/gender.py. Names are ordinary
# given names and surnames, or made up; none is a customer.
BRANCHES: List[Tuple[str, Optional[str]]] = [
    # Nothing to classify.
    ("none", None),
    ("empty", ""),
    ("spaces", "   "),
    ("tab and newline", "\t\n"),
    ("zero width space", "​"),
    ("zero width only", "​‌‍﻿­"),
    ("nbsp only", " "),
    ("ideographic space", "　"),
    ("ascii separators", "\x1c\x1d\x1e\x1f"),
    ("punctuation only", "..."),
    ("dash only", "-"),
    ("em dash only", "—"),
    ("guillemets only", "«»"),
    ("brackets only", "()"),
    ("quotes only", "''"),
    ("punctuation and dashes", ".-—–,"),
    ("dashes then punctuation", "-.-"),
    # Companies and non-persons, refused before any name rule.
    ("organisation", "ТОВ Ромашка"),
    ("organisation alone", "ТОВ"),
    ("organisation last", "Ромашка ТОВ"),
    ("organisation latin", "Shop Olena"),
    ("organisation latin dotted", "ltd. Smith"),
    ("organisation word", "Олена Магазин"),
    ("organisation beside a patronymic", "ТЗОВ Олена Петрівна Шевченко"),
    ("organisation before a non-person", "ТОВ Тест"),
    ("non-person before an organisation", "Тест ТОВ"),
    ("two-letter company marker is no marker", "Чп Олена"),
    ("non-person", "test test"),
    ("non-person alone", "Test"),
    ("non-person beside a name", "Тест Олена"),
    ("non-person handle", "Instagram"),
    ("non-person customer", "Покупець Олена"),
    ("non-person unknown", "Невідомо"),
    ("non-person russian no", "нет"),
    ("two-letter non-person is no marker", "Ні Олена"),
    ("non-person beside a patronymic", "Клієнт Олена Петрівна"),
    # Sole traders: a person, the marker stripped.
    ("sole trader male", "ФОП Шевченко Андрій Іванович"),
    ("sole trader female", "ФОП Коваленко Олена Петрівна"),
    ("sole trader given", "ФОП Олена"),
    ("sole trader two letters", "ип Андрій"),
    ("sole trader long form", "Фізична-Особа-Підприємець Олена Коваленко"),
    ("sole trader alone", "ФОП"),
    ("sole trader twice", "ФОП ФОП"),
    ("sole trader folded from doubled letters", "Ііп Олена"),
    ("sole trader votes in the agreement", "ФОП Ковальська Петрова"),
    ("sole trader beside a company", "ФОП ТОВ Олена"),
    # Digits.
    ("digits beside a name", "Олена 123"),
    ("digits alone", "123"),
    ("digit inside a token", "Олена2 Коваленко"),
    ("phone number", "+380501234567"),
    ("arabic-indic digit", "Олена ٣"),
    ("fullwidth digit", "Олена ３"),
    ("devanagari digit", "१२ Андрій"),
    ("year beside a name", "Олена Коваленко 1990"),
    ("superscript two is no decimal", "Олена² Коваленко"),
    ("roman numeral is no decimal", "Олена Ⅷ"),
    ("digits only tokens", "1 2 3"),
    ("digit tokens beside a patronymic", "1990 Олена Іванівна"),
    # Layer 1: the patronymic, on three tokens or more.
    ("patronymic female", "Шевченко Олена Іванівна"),
    ("patronymic male", "Шевченко Андрій Іванович"),
    ("patronymic -ївна", "Ковальчук Марія Андріївна"),
    ("patronymic -овна", "Петрова Ольга Петровна"),
    ("patronymic -евна", "Іванова Ірина Сергеевна"),
    ("patronymic -євна", "Іванова Ірина Сергєвна"),
    ("patronymic -ична", "Коваленко Ольга Ільїнична"),
    ("patronymic -ивна", "Коваленко Ольга Ілливна"),
    ("patronymic -йович", "Ковальчук Андрій Сергійович"),
    ("patronymic -ьович", "Ковальчук Андрій Васильович"),
    ("patronymic -евич", "Ковальчук Андрій Сергеевич"),
    ("patronymic -євич", "Ковальчук Андрій Сергєвич"),
    ("patronymic first", "Іванівна Олена Шевченко"),
    ("patronymic middle", "Олена Іванівна Шевченко"),
    ("two patronymics, the last pops", "Іванівна Петрович Олена"),
    ("patronymic too short", "Олена Коваленко Овна"),
    ("patronymic four letters", "Олена Коваленко Евич"),
    ("patronymic latin female", "Shevchenko Olena Ivanivna"),
    ("patronymic latin male", "Shevchenko Andrii Ivanovych"),
    ("patronymic latin -ovich", "Ivanov Ivan Ivanovich"),
    ("patronymic latin -evich", "Petrov Petr Sergeevich"),
    ("patronymic latin -ovna", "Petrova Olga Petrovna"),
    ("patronymic latin -ichna", "Kovalenko Olga Ilinichna"),
    ("patronymic latin -yivna", "Kovalenko Mariia Andriyivna"),
    ("patronymic latin -evna", "Ivanova Irina Sergeevna"),
    ("patronymic latin -evych", "Kovalchuk Andrii Serhievych"),
    ("patronymic latin -yovych", "Kovalchuk Andrii Serhiyovych"),
    ("patronymic latin short", "Olena Kovalenko Ovna"),
    ("patronymic mixed scripts", "Olena Іванівна Коваленко"),
    ("cyrillic patronymic shape in latin", "Olena Ivanivna Kovalenko Ivanovna"),
    ("latin shape on a cyrillic token", "Олена Коваленко Ivanivнa"),
    ("patronymic beside digits", "Олена Іванівна 12"),
    # The two-token trap: an -ович token beside one other is a surname.
    ("two tokens -ович", "Олена Данилевич"),
    ("two tokens -ович first", "Данилевич Олена"),
    ("two tokens -ович male", "Андрій Данилевич"),
    ("two tokens both patronymic shaped", "Данилевич Андрійович"),
    ("two tokens -івна", "Іванівна Коваленко"),
    ("one token -ович", "Петрович"),
    ("one token -івна", "Іванівна"),
    # Level one of the trap: a bare -ич.
    ("bare -ич", "Марія Мицкевич"),
    ("bare -ич first", "Мицкевич Марія"),
    ("bare -ич three tokens", "Мицкевич Андрій Марич"),
    # Layer 2: the dictionary.
    ("dictionary female", "Олена"),
    ("dictionary male", "Андрій"),
    ("dictionary latin female", "Olena"),
    ("dictionary latin male", "Andrii"),
    ("dictionary through homoglyphs female", "Agata"),
    ("dictionary through homoglyphs male", "Stefan"),
    ("dictionary through homoglyphs with a surname", "Adam Kovalenko"),
    ("dictionary name surname", "Олена Коваленко"),
    ("dictionary surname name", "Коваленко Олена"),
    ("dictionary -ина female", "Галина Коваленко"),
    ("dictionary -іна female", "Ірина Коваленко"),
    ("dictionary christina", "Христина Коваленко"),
    ("dictionary vasylyna", "Василина Коваленко"),
    ("dictionary maryna", "Марина Коваленко"),
    ("dictionary -о male", "Дмитро Мельник"),
    ("dictionary -а male", "Микола Бойко"),
    ("dictionary consonant female", "Любов Кравчук"),
    ("dictionary latin pair", "Olena Kovalenko"),
    ("dictionary latin male pair", "Andrii Bondarenko"),
    ("dictionary orthographic variant", "Ирина Шевченко"),
    ("dictionary russian spelling", "Елена Коваленко"),
    ("dictionary diminutive", "Оксанка"),
    # Two recognised names: the female one is the given name.
    ("female over bare surname", "Борис Надія"),
    ("female over bare surname, given first", "Надія Борис"),
    ("female over klym", "Клим Надія"),
    ("female over bohdan", "Богдан Надія"),
    ("female over tykhon", "Тихон Надія"),
    ("female over khoma", "Хома Надія"),
    ("female over kuzma", "Кузьма Надія"),
    ("two females", "Олена Ірина"),
    ("two males", "Андрій Сергій"),
    ("female and unisex", "Олена Саша"),
    ("unisex and female", "Саша Олена"),
    ("two unisex", "Саша Женя"),
    ("male and unisex", "Андрій Саша"),
    ("unisex and male", "Саша Андрій"),
    ("two females and a male", "Олена Ірина Андрій"),
    ("a female twice and a male", "Олена Олена Андрій"),
    ("a male twice and a female", "Андрій Андрій Олена"),
    ("one female twice", "Олена Олена"),
    ("latin female over cyrillic male", "Olena Борис"),
    ("latin through homoglyphs and cyrillic", "Agata Олена"),
    ("known by homoglyphs and surname shaped", "Stefan Ivanova"),
    # Known only through its homoglyphs and shaped like a Latin surname
    # (-ina), so the one other known name is the only one not surname-shaped.
    ("one of two known names is not surname-shaped", "Olena Xristina"),
    ("unisex only through its homoglyphs", "Sima"),
    ("unisex only through its homoglyphs, with a surname", "Sima Kovalenko"),
    # Unisex names are refused, not guessed.
    ("unisex sasha", "Саша"),
    ("unisex zhenya", "Женя"),
    ("unisex valya", "Валя"),
    ("unisex with an invariant surname", "Саша Коваленко"),
    ("unisex with a female surname", "Женя Петрова"),
    ("unisex with a male surname", "Саша Петров"),
    ("unisex asya with a female surname", "Ася Петрова"),
    ("unisex latin sasha", "Sasha"),
    ("unisex latin zhenya", "Zhenya"),
    ("unisex latin slava", "Slava"),
    ("unisex latin with a surname", "Sasha Petrova"),
    ("unisex latin with a male surname", "Sasha Petrov"),
    # Layer 3: morphology of an unknown given name.
    ("morphology female", "Мирослана Коваленко"),
    ("morphology female alone", "Мирослана"),
    ("morphology male", "Гордислав Коваленко"),
    ("morphology male alone", "Гордислав"),
    ("morphology ambiguous ending", "Добрило Коваленко"),
    ("morphology unrecognised ending", "Олена́"),
    ("morphology on a surname alone", "Ковальчук"),
    ("morphology male gated by shape", "Ковальчук Тарасенко"),
    ("morphology male against a female surname", "Гордислав Петрова"),
    ("morphology female against a male surname", "Мирослана Петров"),
    ("morphology female with a female surname", "Мирослана Петрова"),
    ("morphology male with a male surname", "Гордислав Петров"),
    ("morphology latin female", "Myroslana Kovalenko"),
    ("morphology latin male", "Hordyslav Kovalenko"),
    ("morphology latin ambiguous", "Dobrylo Kovalenko"),
    ("morphology mixed scripts", "Оlena Коваленко"),
    ("exception male vowel", "Ілюша Коваленко"),
    ("exception male -о", "Грицько Коваленко"),
    ("exception female consonant", "Кармен Коваленко"),
    ("female consonant exception alone", "Нінель"),
    ("male vowel exception alone", "Зося"),
    # Role resolution without a recognised name.
    ("given by elimination", "Мирослана Коваленко"),
    ("single token", "Ковальчук"),
    ("single unknown token", "Зорислава"),
    ("role unresolved, female agreement", "Ковальська Петрова"),
    ("role unresolved, female agreement russian", "Іванова Сидорова"),
    ("role unresolved, female with invariant", "Петрова Шевченко"),
    ("role unresolved, male", "Ковальський Петров"),
    ("role unresolved, disagreement", "Іванова Ковальчук"),
    ("role unresolved, three surnames", "Петрова Іванова Сидорова"),
    ("role unresolved, latin", "Petrova Ivanova"),
    ("role unresolved, latin male", "Petrov Ivanov"),
    ("role unresolved, invariant pair", "Шевченко Коваленко"),
    ("role unresolved, mixed", "Ковальська Шевченко Петров"),
    ("candidates two", "Мирослана Зорислава"),
    # Layer 4: a marked surname.
    ("surname marks female", "Ася Петрова"),
    ("surname marks male", "Саша Петров"),
    ("surname marks male -ський", "Саша Ковальський"),
    ("surname marks female -ська", "Саша Ковальська"),
    ("surname marks female -ая", "Саша Толстая"),
    ("surname marks male -ий", "Саша Чорний"),
    ("surname too short to mark", "Саша Ова"),
    ("surname invariant -ук", "Саша Ковальчук"),
    ("surname latin marked", "Sasha Ivanova"),
    # Layer 5: refusals of every kind.
    ("unknown", "Зорил"),
    ("unknown symbols", "@@@ ###"),
    ("unknown emoji", "\U0001f338"),
    ("unknown cjk", "李华"),
    ("unknown greek", "ΟΔΥΣΣΕΥΣ"),
    ("unknown hangul", "김민수"),
    ("e-mail", "olena@example.com"),
    ("e-mail with a name", "Олена olena@example.com"),
    ("marketplace handle", "@olena_shop"),
    ("url", "https://example.com/olena"),
]


def _upper_first(word: str) -> str:
    return word[:1].upper() + word[1:]


def unicode_edges() -> List[Tuple[str, Optional[str]]]:
    """The text CPython reads differently from Rust's defaults: apostrophes,
    hyphens, scripts, look-alike letters, combining marks, case, every kind
    of whitespace, zero widths, NUL, and length."""
    nfd = lambda s: unicodedata.normalize("NFD", s)  # noqa: E731
    out: List[Tuple[str, Optional[str]]] = [
        # The apostrophes the fold drops, and the ones it does not.
        ("apostrophe ascii", "Мар'яна Коваленко"),
        ("apostrophe modifier", "Марʼяна Коваленко"),
        ("apostrophe right quote", "Мар’яна Коваленко"),
        ("apostrophe left quote", "Мар‘яна Коваленко"),
        ("apostrophe backtick", "Мар`яна Коваленко"),
        ("apostrophe prime", "Мар′яна Коваленко"),
        ("apostrophe double quote", 'Мар"яна Коваленко'),
        ("apostrophe at the edges", "'Мар'яна'"),
        ("apostrophe modifier at the edges", "ʼМарʼянаʼ"),
        ("apostrophe surname", "Олена Д'Арк"),
        ("apostrophe latin", "Mar'yana Kovalenko"),
        # Hyphens and dashes.
        ("hyphenated given", "Анна-Марія Коваленко"),
        ("hyphenated surname", "Олена Шевченко-Ковальчук"),
        ("hyphen joins two names", "Олена-Коваленко"),
        ("hyphen around", "-Олена-"),
        ("em dash around", "—Олена—"),
        ("en dash after", "Олена–"),
        ("dash then punctuation stays", "-.Олена.-"),
        ("punctuation then dash goes", ".-Олена-."),
        ("dashes between", "Олена — Коваленко"),
        ("minus sign is no dash", "−Олена"),
        ("figure dash is no dash", "‒Олена"),
        # Punctuation.
        ("brackets", "(Олена) [Коваленко]"),
        ("guillemets", "«Олена» Коваленко"),
        ("trailing dot", "Олена. Коваленко."),
        ("comma inside", "Олена,Коваленко"),
        ("comma after", "Коваленко, Олена"),
        ("number sign", "№Олена"),
        ("slash inside", "Олена/Андрій"),
        ("underscore", "_Олена_"),
        ("ampersand pair", "Олена & Андрій"),
        ("plus pair", "Олена + Андрій"),
        # Latin, Cyrillic and the letters that look alike.
        ("latin a in a cyrillic name", "Aнна Коваленко"),
        ("latin o in a cyrillic name", "Оlеna"),
        ("cyrillic in a latin name", "Olеna Kovalenko"),
        ("latin name, cyrillic surname", "Olena Коваленко"),
        ("cyrillic name, latin surname", "Олена Kovalenko"),
        ("homoglyph only", "Mapuя"),
        ("every homoglyph letter", "abcdefghijklmnopqrstuvwxyz"),
        ("latin with a diacritic", "José Kovalenko"),
        ("latin ž", "Božena Коваленко"),
        ("latin dotless i", "ırina"),
        ("latin capital dotted I", "İrina"),
        ("kelvin sign", "Kim"),
        ("angstrom sign", "Ånna"),
        ("ohm sign", "Ωlena"),
        ("fullwidth latin", "Ｏｌｅｎａ"),
        ("math bold latin", "\U0001d40e\U0001d425\U0001d41e\U0001d427\U0001d41a"),
        ("cyrillic extended", "Ԁԁ Олена"),
        ("cyrillic supplement end", "ԯ԰"),
        ("cyrillic outside the class", "ᲀᲁ"),
        ("greek capital sigma", "Σ"),
        ("greek sigma at the end", "ΑΣ"),
        ("greek sigma in the middle", "ΑΣΑ"),
        ("greek sigma after an apostrophe", "Α'Σ"),
        ("greek sigma after a combining mark", "ΆΣ"),
        ("greek sigma before a mark", "ΑΣ́"),
        ("greek sigma before a letter after a mark", "ΑΣ́Α"),
        ("greek sigma twice", "ΣΣ"),
        ("greek sigma beside cyrillic", "ОΣ"),
        ("greek sigma beside a digit", "1Σ"),
        ("greek sigma beside a soft hyphen", "Α­Σ"),
        ("sharp s capital", "ẞOLENA"),
        ("title-case digraph", "ǅana"),
        # Combining marks and normalisation.
        ("nfd short i", nfd("Андрій Коваленко")),
        ("nfd yi", nfd("Ївга Коваленко")),
        ("nfd yo", nfd("Пётр Коваленко")),
        ("nfd latin", nfd("José Kovalenko")),
        ("nfd every name", nfd("Шевченко Андрій Іванович")),
        ("breve after i composes", "Андрй"),
        ("diaeresis after i composes", "їрина"),
        ("stress mark on a vowel", "Оле́на Коваленко"),
        ("stress mark at the end", "Олена́"),
        ("marks out of order", "Olệna"),
        ("marks in order", "Olệna"),
        ("mark alone", "́"),
        ("mark first", "́Олена"),
        ("mark after a space", "Олена ́Коваленко"),
        ("singleton decomposition", "Å"),
        ("excluded composition", "क़ख़"),
        ("hangul jamo compose", "각"),
        ("hangul old jamo stay", "ᄀᅶᆨ"),
        ("hangul syllable and trailing jamo", "각"),
        ("ypogegrammeni", "ᾄ"),
        ("tibetan non-starter decomposition", "ཱི"),
        ("cgj blocks", "e͏́"),
        ("zero width between letter and mark", "e​́"),
        # Case.
        ("upper", "ОЛЕНА КОВАЛЕНКО"),
        ("lower", "олена коваленко"),
        ("mixed case", "оЛЕНА кОВАЛЕНКО"),
        ("upper latin", "OLENA KOVALENKO"),
        ("upper patronymic", "ШЕВЧЕНКО АНДРІЙ ІВАНОВИЧ"),
        ("upper ukrainian letters", "ЇЖАК ҐАНОК ЄВА"),
        # Every kind of space, and what is not one.
        ("nbsp between", "Олена Коваленко"),
        ("narrow nbsp between", "Олена Коваленко"),
        ("thin space between", "Олена Коваленко"),
        ("ideographic space between", "Олена　Коваленко"),
        ("tab between", "Олена\tКоваленко"),
        ("newline between", "Олена\nКоваленко"),
        ("crlf between", "Олена\r\nКоваленко"),
        ("vertical tab between", "Олена\x0bКоваленко"),
        ("form feed between", "Олена\x0cКоваленко"),
        ("next line between", "Олена\x85Коваленко"),
        ("line separator between", "Олена Коваленко"),
        ("paragraph separator between", "Олена Коваленко"),
        ("ogham space between", "Олена Коваленко"),
        ("medium math space between", "Олена Коваленко"),
        ("file separator between", "Олена\x1cКоваленко"),
        ("group separator between", "Олена\x1dКоваленко"),
        ("record separator between", "Олена\x1eКоваленко"),
        ("unit separator between", "Олена\x1fКоваленко"),
        ("mongolian vowel separator is no space", "Олена᠎Коваленко"),
        ("zero width space joins", "Олена​Коваленко"),
        ("zero width non-joiner joins", "Олена‌Коваленко"),
        ("zero width joiner joins", "Олена‍Коваленко"),
        ("byte order mark joins", "Олена﻿Коваленко"),
        ("soft hyphen joins", "Оле­на"),
        ("word joiner stays", "Олена⁠Коваленко"),
        ("leading and trailing spaces", "  Олена   Коваленко  "),
        ("every space at once", "\t\n\x0b\x0c\r\x1c\x1d\x1e\x1f \x85  "
                                "        "
                                "       　Олена"),
        ("zero width around a space", "Олена​ ​Коваленко"),
        ("nbsp beside a space", "Олена  Коваленко"),
        # NUL and controls.
        ("nul alone", "\x00"),
        ("nul between", "Олена\x00Коваленко"),
        ("nul token", "Олена \x00"),
        ("nul at the end", "Олена Коваленко\x00"),
        ("bell", "Олена\x07"),
        ("delete", "\x7fОлена"),
        # Length. Longer ones are the randomised comparison's.
        ("long token", "а" * 1500),
        ("long row", "Олена " * 120 + "Коваленко"),
        ("long row of surnames", "Петрова " * 100),
        ("long patronymic row", "Шевченко " * 80 + "Олена Іванівна"),
        ("many digits", "1" * 600),
    ]
    return out


def sweeps() -> List[Tuple[str, Optional[str]]]:
    """Every dictionary entry, every marker, every suffix and every ending,
    each where its table is read."""
    D, G = _data(), _gender()
    out: List[Tuple[str, Optional[str]]] = []
    seen = set()

    def add(label: str, name: str) -> None:
        if name not in seen:
            seen.add(name)
            out.append((label, name))

    for block in ("FEMALE_NAMES", "MALE_NAMES", "FEMALE_LATIN", "MALE_LATIN",
                  "MALE_VOWEL_ENDING", "MALE_O_ENDING", "FEMALE_CONSONANT_ENDING",
                  "UNISEX_NAMES"):
        alone = block in ("MALE_VOWEL_ENDING", "MALE_O_ENDING", "FEMALE_CONSONANT_ENDING",
                          "UNISEX_NAMES")
        for word in D._words(getattr(D, block)):
            surname = "Kovalenko" if word.isascii() else "Коваленко"
            add(f"{block} with a surname", f"{_upper_first(word)} {surname}")
            # The exceptions and the unisex names decide on their own too.
            if alone:
                add(f"{block} alone", word)
    for word in D._words(D.SURNAME_LEXICON):
        add("SURNAME_LEXICON alone", word)
        add("SURNAME_LEXICON after a female name", f"Мирослана {word}")
        add("SURNAME_LEXICON after a male name", f"Гордислав {word}")
    for block in ("ORG_MARKERS", "NON_PERSON_MARKERS", "SOLE_TRADER_MARKERS"):
        for word in D._words(getattr(D, block)):
            add(f"{block} alone", word)
            add(f"{block} before a name", f"{word} Олена Коваленко")
    for shapes, stem, given in (("SURNAME_SHAPES", "Дуб", "Мирослана"),
                                ("SURNAME_SHAPES_LATIN", "Dub", "Myroslana"),
                                ("SURNAME_FEMALE_MARKED", "Дуб", "Ася"),
                                ("SURNAME_MALE_MARKED", "Дуб", "Ася"),
                                ("SURNAME_INVARIANT", "Дуб", "Ася")):
        for suffix in getattr(D, shapes):
            add(f"{shapes} alone", stem + suffix)
            add(f"{shapes} after a name", f"{given} {stem}{suffix}")
            add(f"{shapes} after a male name", f"Гордислав {stem}{suffix}")
            add(f"{shapes} pair", f"{stem}{suffix} {stem}ко")
    for pattern, stem in ((G._PATRONYMIC_F, "Петр"), (G._PATRONYMIC_M, "Петр"),
                          (G._PATRONYMIC_F_LAT, "Petr"), (G._PATRONYMIC_M_LAT, "Petr")):
        latin = stem.isascii()
        for suffix in _alternatives(pattern):
            row = "Kovalenko Myroslana" if latin else "Коваленко Мирослана"
            add("patronymic suffix, three tokens", f"{row} {stem}{suffix}")
            add("patronymic suffix, two tokens", f"{row.split()[1]} {stem}{suffix}")
            add("patronymic suffix, bare", suffix)
            add("patronymic suffix, too short", f"{row} {suffix[-4:]}")
    for ending in (*G._VOWEL_FEMALE_ENDINGS, *G._AMBIGUOUS_ENDINGS, *sorted(G._CONSONANTS)):
        add("ending alone", f"Зорил{ending}")
        add("ending with a surname", f"Зорил{ending} Коваленко")
        add("ending against a female surname", f"Зорил{ending} Петрова")
        add("ending against a male surname", f"Зорил{ending} Петров")
    for cp, to in sorted(G._FOLD.items()):
        add("fold key inside", f"Зор{chr(cp)}{chr(cp)}ана Коваленко")
    for cp, to in sorted(G._HOMOGLYPH.items()):
        add("homoglyph letter", f"{chr(cp)}ana Kovalenko")
    return out


def cases() -> List[Tuple[str, Optional[str], bool]]:
    """Every case of the contract, in order, each name once: `(label, name,
    detailed)`. A hand-written case carries its tokens and roles as well as
    its verdict; a sweep's, the verdict alone."""
    out: List[Tuple[str, Optional[str], bool]] = []
    seen = set()
    hand = [(label, name, True) for label, name in (*BRANCHES, *unicode_edges())]
    swept = [(label, name, False) for label, name in sweeps()]
    for label, name, detailed in (*hand, *swept):
        if name not in seen:
            seen.add(name)
            out.append((label, name, detailed))
    return out


def judged(name: Optional[str], detailed: bool = True) -> Dict[str, Any]:
    """What Python makes of one name: its tokens and the roles when
    `detailed`, and the verdict."""
    G = _gender()
    out: Dict[str, Any] = {}
    if detailed:
        tokens = G.tokenise(name)
        out["tokens"] = tokens
        if tokens:
            roles = G._resolve_roles(tokens)
            out["roles"] = [roles.given, roles.surname, roles.patronymic_gender,
                            list(roles.flags), roles.given_is_certain]
    out["verdict"] = list(G.classify(name))
    return out


# ── CPython's answers on the text tables' own inputs ─────────────────────────

def nfc_cases() -> List[List[List[int]]]:
    """`[input, NFC(input)]` as code points: every canonical decomposition,
    every composed pair from its parts and from NFD, marks in and out of
    order, Hangul, and a seeded sample of mark runs."""
    rng = random.Random(RANDOM_SEED)
    data = _nfc_tables()
    marks = [cp for a, b, _ in data["ccc"] for cp in range(a, b + 1)]
    bases = sorted({first for first, _, _ in data["composition"]})
    seconds = sorted({second for _, second, _ in data["composition"]})
    inputs: List[str] = []
    for cp, _ in data["decomposition"]:
        inputs.append(chr(cp))
    for first, second, composite in data["composition"]:
        inputs.append(unicodedata.normalize("NFD", chr(composite)))
    # Each mark after the acute, so the reordering reads every class.
    for cp in marks:
        inputs.append("á" + chr(cp))
    hangul = list(HANGUL_NFC_INPUTS)
    inputs.extend(hangul)
    for _ in range(800):
        text = []
        for _ in range(rng.randint(1, 8)):
            pick = rng.random()
            if pick < 0.3:
                text.append(chr(rng.choice(bases)))
            elif pick < 0.55:
                text.append(chr(rng.choice(seconds)))
            elif pick < 0.85:
                text.append(chr(rng.choice(marks)))
            elif pick < 0.95:
                text.append(rng.choice(hangul))
            else:
                text.append(chr(rng.choice(data["decomposition"])[0]))
        inputs.append("".join(text))
    out, seen = [], set()
    for text in inputs:
        if text not in seen:
            seen.add(text)
            out.append([[ord(c) for c in text],
                        [ord(c) for c in unicodedata.normalize("NFC", text)]])
    return out


def lower_cases() -> List[List[List[int]]]:
    """`[input, input.lower()]`: the capital sigma beside cased, ignorable
    and other characters, and the one mapping to two characters."""
    rng = random.Random(RANDOM_SEED + 1)
    pieces = [SIGMA, SIGMA, "A", "a", "Α", "α", "ǅ", "'", ".", ":",
              "­", "́", "ʰ", "ͅ", "’", "·", "1", " ", "-",
              "李", "İ", "K", "ẞ", "\x00"]
    inputs = [SIGMA, SIGMA * 2, SIGMA * 3, "İ", "İ" + SIGMA, "A" + SIGMA]
    for _ in range(400):
        inputs.append("".join(rng.choice(pieces) for _ in range(rng.randint(1, 7))))
    out, seen = [], set()
    for text in inputs:
        if text not in seen:
            seen.add(text)
            out.append([[ord(c) for c in text], [ord(c) for c in text.lower()]])
    return out


def render_tables() -> str:
    return _dump(tables())


def render() -> str:
    G = _gender()
    contract = {
        "about": "Generated by tests/rust_gender_contract.py from the Python app; "
                 "regenerate with `python tests/rust_gender_contract.py`. Do not edit.",
        "rules_version": G.RULES_VERSION,
        "logic_sha256": logic_digest(),
        "unicode_version": unicodedata.unidata_version,
        "genders": list(G.GENDERS),
        "confidence_ladder": list(G.CONFIDENCE_LADDER),
        **verdict_values(),
        "space": _class_of(re.compile(r"\s")),
        "latin_class": _class_of(G._LATIN),
        "cyrillic_class": _class_of(G._CYRILLIC),
        "nfc_cases": nfc_cases(),
        "lower_cases": lower_cases(),
        "cases": [{"label": label, "name": name, **judged(name, detailed)}
                  for label, name, detailed in cases()],
    }
    return _dump(contract)


def _dump(obj: Dict[str, Any]) -> str:
    """JSON with one entry of every list on a line of its own, so a change
    reads as a change of lines."""
    def one(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))

    lines = ["{"]
    items = list(obj.items())
    for n, (key, value) in enumerate(items):
        comma = "," if n < len(items) - 1 else ""
        if isinstance(value, list) and value:
            lines.append(f" {one(key)}: [")
            lines.extend(f"  {one(item)}{',' if m < len(value) - 1 else ''}"
                         for m, item in enumerate(value))
            lines.append(f" ]{comma}")
        else:
            lines.append(f" {one(key)}: {one(value)}{comma}")
    lines.append("}")
    return "\n".join(lines) + "\n"


# ── the randomised comparison ────────────────────────────────────────────────

# Look-alike letters, both ways.
_LOOK_ALIKE = {"а": "a", "е": "e", "о": "o", "р": "p", "с": "c", "у": "y", "х": "x",
               "і": "i", "к": "k", "в": "B", "н": "H", "т": "T", "м": "M", "ј": "j"}
_LOOK_ALIKE.update({v: k for k, v in list(_LOOK_ALIKE.items())})
_SEPARATORS = [" ", " ", " ", " ", "  ", "\t", "\n", "\r\n", "\x0b", "\x0c", " ",
               " ", " ", "　", "\x1c", "\x1d", "\x1e", "\x1f", "\x85",
               " ", " ", " ", "​", "﻿", "­", "‌",
               "‍", "᠎", "⁠", ",", ", ", ".", " - ", "-", "–", "—", "/",
               "\x00", " ​ ", "  "]
_EDGES = ["(", ")", "«", "»", '"', "'", "`", "ʼ", "’", "‘", "-", "–", "—", ".", ",", "_",
          "№", "@", "!", "?", "[", "]", "{", "}", "+", "*", "#", "<", ">", "=", "~", "^",
          "$", "%", "&", "|", "\\", "/", ";", ":", "−", "‒"]
_MARKS = ["́", "̀", "̆", "̈", "̂", "̃", "̧", "̣",
          "ͅ", "̓", "͏", "ְ", "़", "ཱ", "〪", "᷀"]
_DIGITS = ["0", "1", "7", "9", "٠", "٣", "۵", "१", "３",
           "\U0001d7ce", "²", "Ⅷ", "½", "༠"]
_ODD = [SIGMA, "σ", "ς", "İ", "ı", "K", "Å", "Ω",
        "ẞ", "ǅ", "ß", "ŉ", "각", "가", "ᆨ",
        "\U0001f338", "\U0001f469‍\U0001f467", "李", "Ｏ", "\U0001d40e",
        "\x00", "\x07", "\x7f", "�", "", "\U0010fffd", "क़", "ཱི",
        "ᲀ", "ԯ", "Ԁ", "ӿ", "Ѐ", "Ӑ", "Й"]


def _homoglyph_renderings() -> List[str]:
    """The folded dictionary typed on a Latin keyboard, where every letter
    has a look-alike: the names the dictionary knows only through
    `_cyrillicise`, two spellings each."""
    G = _gender()
    plain = {"а": "a", "в": "v", "с": "s", "д": "d", "е": "e", "ф": "f", "г": "g",
             "н": "n", "и": "i", "к": "k", "л": "l", "м": "m", "о": "o", "р": "r",
             "т": "t", "у": "u", "х": "x", "з": "z"}
    other = {**plain, "в": "w", "с": "c", "н": "h", "и": "j", "к": "q", "р": "p",
             "у": "y"}
    out = []
    for word in sorted(G._FEMALE | G._MALE | G._AMBIGUOUS | G._FEMALE_CONS):
        for letters in (plain, other):
            if all(c in letters for c in word):
                out.append("".join(letters[c] for c in word))
    return out


def _fragments() -> List[str]:
    """What names are made of here: every dictionary entry, marker and
    surname, the dictionary through its homoglyphs, and synthetic stems
    with every ending the rules read."""
    D, G = _data(), _gender()
    words: List[str] = []
    for block in ("FEMALE_NAMES", "MALE_NAMES", "FEMALE_LATIN", "MALE_LATIN",
                  "MALE_VOWEL_ENDING", "MALE_O_ENDING", "FEMALE_CONSONANT_ENDING",
                  "UNISEX_NAMES", "SURNAME_LEXICON", "ORG_MARKERS", "NON_PERSON_MARKERS",
                  "SOLE_TRADER_MARKERS"):
        words.extend(D._words(getattr(D, block)))
    words.extend(_homoglyph_renderings())
    stems = ["Дуб", "Зорил", "Мирослан", "Гордислав", "Петр", "Ковал", "Dub", "Zoryl", "Petr"]
    # Sorted where a set: a set's order follows the hash seed, and the draw
    # must be the same draw on every run.
    endings = [*D.SURNAME_SHAPES, *D.SURNAME_SHAPES_LATIN, *D.SURNAME_FEMALE_MARKED,
               *D.SURNAME_MALE_MARKED, *D.SURNAME_INVARIANT, *G._VOWEL_FEMALE_ENDINGS,
               *G._AMBIGUOUS_ENDINGS, *sorted(G._CONSONANTS)]
    for pattern in (G._PATRONYMIC_F, G._PATRONYMIC_M, G._PATRONYMIC_F_LAT, G._PATRONYMIC_M_LAT):
        endings.extend(_alternatives(pattern))
    words.extend(stem + ending for stem in stems for ending in endings)
    return words


def _mutated(rng: random.Random, word: str, fragments: Sequence[str]) -> str:
    roll = rng.random()
    if roll < 0.35:
        return word
    if roll < 0.45:
        return rng.choice([word.upper(), word.lower(), word.title(), word.swapcase()])
    if roll < 0.52:
        return "".join(c.upper() if rng.random() < 0.5 else c.lower() for c in word)
    if roll < 0.58:
        return unicodedata.normalize(rng.choice(["NFD", "NFKD", "NFKC"]), word)
    if roll < 0.66 and word:
        at = rng.randint(0, len(word))
        return word[:at] + rng.choice(_MARKS) + word[at:]
    if roll < 0.73:
        return "".join(_LOOK_ALIKE.get(c, c) if rng.random() < 0.4 else c for c in word)
    if roll < 0.78 and word:
        at = rng.randint(0, len(word))
        return word[:at] + rng.choice(["'", "ʼ", "’", "`", "‘", "-", "­", "​"]) + word[at:]
    if roll < 0.83:
        at = rng.randint(0, len(word))
        return word[:at] + rng.choice(_DIGITS) + word[at:]
    if roll < 0.88:
        return rng.choice(_EDGES) + word + rng.choice(_EDGES)
    if roll < 0.92 and word:
        at = rng.randint(0, len(word))
        return word[:at] + rng.choice(_ODD) + word[at:]
    if roll < 0.95:
        return word + rng.choice(fragments).lower()
    if roll < 0.98:
        cp = rng.randint(0, sys.maxunicode)
        while 0xD800 <= cp <= 0xDFFF:
            cp = rng.randint(0, sys.maxunicode)
        return word + chr(cp)
    return word * rng.randint(2, 40)


def random_names(seed: int = RANDOM_SEED, count: int = RANDOM_COUNT) -> List[Optional[str]]:
    """`count` names from `seed`: fragments, mutated, joined by every kind of
    separator, now and then empty, null, or very long. No surrogate: a lone
    one cannot reach either copy (the module's docs)."""
    rng = random.Random(seed)
    fragments = _fragments()
    out: List[Optional[str]] = []
    for _ in range(count):
        roll = rng.random()
        if roll < 0.002:
            out.append(None)
            continue
        if roll < 0.006:
            out.append(rng.choice(["", " ", "​", "\x00", "-", "«»", " 　"]))
            continue
        tokens = rng.choice([1, 1, 2, 2, 2, 2, 3, 3, 3, 4, 5, 8])
        parts = [_mutated(rng, rng.choice(fragments), fragments) for _ in range(tokens)]
        text = rng.choice(["", "", "", " ", " ", "​", "﻿", "\t"])
        for n, part in enumerate(parts):
            text += part + (rng.choice(_SEPARATORS) if n < len(parts) - 1 else "")
        text += rng.choice(["", "", "", " ", ".", ",", "\n", "​", "\x00"])
        if roll > 0.9995:
            text = (text + " ") * rng.randint(200, 2000)
        out.append(text)
    return out


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    TABLES_PATH.write_text(render_tables(), encoding="utf-8")
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {TABLES_PATH.relative_to(ROOT)} and {PATH.relative_to(ROOT)}")
