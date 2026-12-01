"""The shared identifier-case vectors.

``tests/vectors/identifier_case_vectors.json`` is what the server's fold
is held to (``Identifiers.fold``, checked by ``IdentifierCaseVectorsTest``),
and what :mod:`pyhoglake.identifiers` is held to here. The count is pinned
on both sides.
"""

import json
import re
from pathlib import Path

import pytest
from test_variant_ddl import _IDENTIFIERS_REL, _kotlin

from pyhoglake import identifiers

PATH = Path(__file__).parent / "vectors" / "identifier_case_vectors.json"
DOC = json.loads(PATH.read_text(encoding="utf-8"))

#: Pinned exactly, so a vector lost to a bad merge fails instead of
#: shrinking coverage in silence. Keep in step with
#: IdentifierCaseVectorFile.EXPECTED_COUNT on the Kotlin side.
EXPECTED_VECTOR_COUNT = 87


def test_vector_file_header_and_count():
    assert DOC["format"] == "hoglake-identifier-case-vectors"
    assert DOC["version"] == 1
    count = (
        len(DOC["fold_cases"]) + len(DOC["pair_cases"]) + len(DOC["resolution_cases"])
    )
    assert count == EXPECTED_VECTOR_COUNT


def test_the_kotlin_side_pins_the_same_count():
    source = _kotlin(
        "server/src/test/kotlin/com/posthog/hoglake/service/IdentifierCaseVectorsTest.kt"
    )
    pinned = re.search(r"const val EXPECTED_COUNT = (\d+)", source)
    assert pinned is not None
    assert int(pinned.group(1)) == EXPECTED_VECTOR_COUNT


def test_the_server_fold_is_the_one_these_vectors_describe():
    # The server's fold lowers 'A'..'Z' and nothing else. If Identifiers.kt
    # ever folds another way, this file's vectors no longer describe it.
    source = _kotlin(_IDENTIFIERS_REL)
    body = source[source.index("fun fold(name: String): String") :]
    body = body[: body.index("fun foldEquals(")]
    assert "in 'A'..'Z'" in body
    assert "lowercase(" not in body


@pytest.mark.parametrize("case", DOC["fold_cases"], ids=lambda c: repr(c["name"]))
def test_fold(case):
    assert identifiers.fold(case["name"]) == case["folded"]


@pytest.mark.parametrize(
    "case", DOC["pair_cases"], ids=lambda c: f"{c['a']!r}~{c['b']!r}"
)
def test_fold_equals(case):
    assert identifiers.fold_equals(case["a"], case["b"]) is case["fold_equal"]
    assert identifiers.fold_equals(case["b"], case["a"]) is case["fold_equal"]


@pytest.mark.parametrize(
    "case",
    DOC["resolution_cases"],
    ids=lambda c: f"{c['requested']!r} in {c['visible']!r}",
)
def test_resolution_cases_follow_from_the_fold(case):
    # pyhoglake resolves nothing itself: the server does. This holds the
    # cases a client that does resolve (the DuckDB extension, through its
    # listings) reads to the same fold as the rest of the file.
    equal = [
        v for v in case["visible"] if identifiers.fold_equals(v, case["requested"])
    ]
    if case["outcome"] == "not_found":
        assert equal == []
    elif case["outcome"] == "ambiguous":
        assert len(equal) > 1 and case["requested"] not in equal
    else:
        assert case["outcome"] == "found"
        assert case["resolves"] in equal
        assert case["resolves"] == case["requested"] or equal == [case["resolves"]]


def test_the_fold_is_not_str_lower():
    kelvin = "\u212a"
    assert kelvin.lower() == "k"
    assert identifiers.fold(kelvin) == kelvin
    assert not identifiers.fold_equals(kelvin, "k")
