"""A router never sends an exception's text to the client.

``raise HTTPException(status_code=500, detail=str(e))`` returns whatever the
exception said: SQL fragments, file paths, hostnames, upstream response bodies,
sometimes a token echoed back by an SDK. It also makes the message the API
contract, so wording changes in a library become breaking changes.

Log the exception (``logger.exception(...)``) and return a fixed message. For an
error the CLIENT caused, raise a ``src.core.exceptions`` type from the service
with a message written for the client.

Flagged, inside an ``except ... as e`` block, when an ``HTTPException`` (positional
or ``detail=``) carries ``str(e)``, ``repr(e)``, ``e`` itself, or an f-string /
``.format`` / ``%`` / ``+`` expression that interpolates ``e``.

Existing sites are counted per file in ``http_exception_text_baseline.json``,
which may only shrink. When this landed the 15 plain 500s were fixed; what is left
are 4xx responses that pass a ``ValueError``'s text through as the client message
(``flows_router`` 422, ``kpi_conversion_router`` 2x 400). Those want a
``BadRequestError`` raised by the service with a message written for the client::

    uv run python tests/unit/architecture/test_no_exception_text_in_http_errors.py --update

A service can leak the same way without an ``HTTPException``: a bare
``KasalError(detail=f"Failed: {e}")`` is a 500 whose body the global handler
sends as it is. ``POST /executions`` returned database and model-resolution
errors like that. So the same shapes are flagged for ``KasalError`` (the base
class only: its subclasses are 4xx refusals written for the client) in the
packages listed in ``KASAL_ERROR_CLEAN``, with no baseline: those are clean and
stay clean. The rest of ``src`` still has such sites (58 in 13 files when this
was added); add a package to the list once its own are fixed.
"""

from __future__ import annotations

import ast
import pathlib
import sys
from collections import Counter

try:
    from . import _ratchet
except ImportError:  # run as a script for --update
    import _ratchet  # type: ignore[no-redef]

BACKEND = pathlib.Path(__file__).resolve().parents[3]
API = BACKEND / "src" / "api"
BASELINE = pathlib.Path(__file__).with_name("http_exception_text_baseline.json")
#: Packages with no ``KasalError`` built from a caught exception. No baseline.
KASAL_ERROR_CLEAN = (
    BACKEND / "src" / "services" / "execution",
    BACKEND / "src" / "services" / "mcp",
)


def _mentions(node: ast.AST, names: set[str]) -> bool:
    return any(isinstance(n, ast.Name) and n.id in names for n in ast.walk(node))


def _raises(call: ast.Call, exception: str) -> bool:
    func = call.func
    name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
    return name == exception


def _detail(call: ast.Call, position: int) -> ast.AST | None:
    for keyword in call.keywords:
        if keyword.arg == "detail":
            return keyword.value
    return call.args[position] if len(call.args) > position else None


def _leaks(tree: ast.AST, exception: str = "HTTPException") -> int:
    # ``detail`` is HTTPException's second positional and KasalError's first.
    position = 1 if exception == "HTTPException" else 0
    hits = 0
    for handler in ast.walk(tree):
        if not isinstance(handler, ast.ExceptHandler) or not handler.name:
            continue
        names = {handler.name}
        for statement in handler.body:
            for node in ast.walk(statement):
                if not isinstance(node, ast.Call) or not _raises(node, exception):
                    continue
                detail = _detail(node, position)
                if detail is not None and _mentions(detail, names):
                    hits += 1
    return hits


def current_counts() -> dict[str, int]:
    counts: Counter[str] = Counter()
    for path in sorted(API.rglob("*.py")):
        hits = _leaks(ast.parse(path.read_text()))
        if hits:
            counts[path.relative_to(BACKEND).as_posix()] = hits
    return dict(counts)


def test_the_detector_sees_the_shapes_it_claims():
    source = """
try:
    pass
except Exception as e:
    raise HTTPException(status_code=500, detail=str(e))
except ValueError as e:
    raise HTTPException(400, f"bad: {e}")
except KeyError as err:
    raise fastapi.HTTPException(status_code=404, detail="missing " + repr(err))
except OSError as e:
    logger.exception("disk")
    raise HTTPException(status_code=500, detail="Internal error")
"""
    assert _leaks(ast.parse(source)) == 3


def test_the_detector_sees_a_kasal_error_and_not_its_subclasses():
    source = """
try:
    pass
except Exception as e:
    raise KasalError(detail=f"Failed to create execution: {str(e)}")
except OSError as e:
    raise KasalError(f"Failed: {e}", status_code=503)
except KeyError as e:
    raise BadRequestError(f"Unknown key {e}")
except ValueError as e:
    logger.exception("create failed for %s", run_id)
    raise KasalError(f"Failed to create execution {run_id}") from e
"""
    assert _leaks(ast.parse(source), "KasalError") == 2


def test_no_kasal_error_carries_exception_text_where_that_was_fixed():
    leaking = {
        path.relative_to(BACKEND).as_posix(): hits
        for package in KASAL_ERROR_CLEAN
        for path in sorted(package.rglob("*.py"))
        if (hits := _leaks(ast.parse(path.read_text()), "KasalError"))
    }
    assert not leaking, (
        "KasalError built from the caught exception (a 500 whose body is the "
        f"exception's text): {leaking}\n\nLog it with logger.exception(...) "
        "and raise a fixed message carrying an id the user can quote; for a "
        "client error, raise BadRequestError / NotFoundError with a message "
        "written for the client."
    )


def test_no_router_gains_an_exception_text_leak():
    grown = _ratchet.grown(_ratchet.load(BASELINE), current_counts())
    assert not grown, (
        "HTTPException detail built from the caught exception "
        "(file: allowed -> now):\n  " + "\n  ".join(grown) + "\n\nLog it with "
        "logger.exception(...) and return a fixed message; for a client error, "
        "raise a src.core.exceptions type from the service instead."
    )


def test_the_baseline_only_shrinks():
    stale = _ratchet.stale(_ratchet.load(BASELINE), current_counts())
    assert not stale, (
        "Fewer leaks than recorded — lower the baseline:\n  "
        + "\n  ".join(stale)
        + "\n\n  uv run python "
        "tests/unit/architecture/test_no_exception_text_in_http_errors.py --update"
    )


if __name__ == "__main__":
    if "--update" not in sys.argv:
        sys.exit("usage: test_no_exception_text_in_http_errors.py --update")
    _ratchet.update(BASELINE, current_counts())
