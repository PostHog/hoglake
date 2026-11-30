"""Identifier case, as the server compares it (``Identifiers.kt``).

hoglake stores namespace, table, view and column names as written and
compares them after folding ASCII ``A``-``Z`` to ``a``-``z``. Nothing else
folds. :func:`fold` is that fold and :func:`fold_equals` the comparison.

Never use :meth:`str.lower` or :meth:`str.casefold` for a name: both map
the Kelvin sign (U+212A) to ``k``, and ``casefold`` maps ``ß`` to ``ss``,
so a client folding that way would take two names the server keeps apart
for one.

Held to ``tests/vectors/identifier_case_vectors.json`` as the server is.
"""

from __future__ import annotations

from typing import Final

_ASCII_UPPER_TO_LOWER: Final[dict[int, int]] = {
    code: code + 32 for code in range(ord("A"), ord("Z") + 1)
}


def fold(name: str) -> str:
    """``name`` with ASCII ``A``-``Z`` lowered and nothing else changed."""
    return name.translate(_ASCII_UPPER_TO_LOWER)


def fold_equals(a: str, b: str) -> bool:
    """Whether the server treats ``a`` and ``b`` as one name."""
    return fold(a) == fold(b)
