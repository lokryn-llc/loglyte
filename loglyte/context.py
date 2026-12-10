from __future__ import annotations

import contextvars
import warnings
from contextlib import suppress
from typing import Any


class _Frame:
    """One active binding scope in the current context.

    Frames form an immutable chain: ``parent`` is the scope that was active when this
    one was entered, and ``merged`` is the complete context this scope exposes.
    ``owner`` identifies the scope object that pushed the frame so that its exit can
    find it again. A frame carries no token and is never mutated, so the same scope
    object can be entered concurrently by any number of threads or tasks.

    ``explicit`` is true for a scope the application wrote (``with logger.bind()``)
    and false for the implicit scope a decorator holds for its bound arguments.
    """

    __slots__ = ("explicit", "fields", "merged", "owner", "parent")

    def __init__(
        self, fields: dict[str, Any], owner: object, parent: _Frame | None, explicit: bool
    ):
        self.fields = fields
        self.owner = owner
        self.parent = parent
        self.explicit = explicit
        self.merged = {**parent.merged, **fields} if parent is not None else dict(fields)


_LOG_CONTEXT: contextvars.ContextVar[_Frame | None] = contextvars.ContextVar(
    "_LOG_CONTEXT", default=None
)


def get_context() -> dict[str, Any]:
    """Return a shallow copy of the currently bound log context."""
    frame = _LOG_CONTEXT.get()
    return frame.merged.copy() if frame is not None else {}


def merge_context(fields: dict[str, Any]) -> dict[str, Any]:
    """Merge without an intermediate context copy; frames remain private/immutable."""
    frame = _LOG_CONTEXT.get()
    return {**frame.merged, **fields} if frame is not None else fields


def push_scope(fields: dict[str, Any], owner: object, *, explicit: bool = True) -> None:
    """Enter a binding scope owned by ``owner`` in the current context."""
    _LOG_CONTEXT.set(_Frame(fields, owner, _LOG_CONTEXT.get(), explicit))


def pop_scope(owner: object, exc: BaseException | None = None) -> None:
    """Leave the innermost scope owned by ``owner`` in the current context.

    Scopes are expected to exit in the reverse order they were entered. When they do
    not (for example two generators that each hold a scope and are advanced in an
    interleaved way), the scope is still removed and every scope entered after it
    keeps its own fields, so the context is repaired and later records are correct.
    The mistake is then reported with a ``RuntimeError``.

    Only explicit scopes count for that report. A decorator's implicit scope never
    reports one, and explicit scopes exit past open implicit ones silently: a scope
    entered in one hook function and exited in another is legitimate even when the
    hooks are decorated, and the decorator never asked for the hook's scope to close.

    ``exc`` is the exception propagating out of the scope's body, if any. A logging
    error must never replace the application's own exception, so in that case the
    problem is attached to ``exc`` as a note (or, on Python 3.10, emitted as a
    ``RuntimeWarning``) instead of being raised.
    """
    top = _LOG_CONTEXT.get()
    if top is not None and top.owner is owner:
        _LOG_CONTEXT.set(top.parent)
        return

    above: list[_Frame] = []
    frame = top
    while frame is not None and frame.owner is not owner:
        above.append(frame)
        frame = frame.parent

    if frame is None:
        problem = "logger binding scope was not entered in this context"
    else:
        # Re-stack the scopes entered after this one onto its parent, dropping only
        # this scope's fields.
        repaired = frame.parent
        for inner in reversed(above):
            repaired = _Frame(inner.fields, inner.owner, repaired, inner.explicit)
        _LOG_CONTEXT.set(repaired)
        if not frame.explicit or not any(inner.explicit for inner in above):
            return
        problem = (
            "logger binding scope exited out of order: a scope entered after it is "
            "still active; the log context has been repaired"
        )

    if exc is None:
        raise RuntimeError(problem)
    if hasattr(exc, "add_note"):
        exc.add_note(f"loglyte: {problem}")
    else:  # pragma: no cover - Python 3.10
        # A warnings-as-errors policy must not replace the application's error.
        with suppress(Warning):
            warnings.warn(f"loglyte: {problem}", RuntimeWarning, stacklevel=3)


class CallScope:
    """The implicit scope a decorated call holds for its bound arguments.

    Class-based (no generator) because it is entered on every call of a decorated
    function that binds arguments. Each instance is used for exactly one call.
    """

    __slots__ = ("_fields",)

    def __init__(self, fields: dict[str, Any]):
        self._fields = fields

    def __enter__(self) -> None:
        push_scope(self._fields, self, explicit=False)

    def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        pop_scope(self, exc)


class _BindingScope:
    __slots__ = ("fields",)

    def __init__(self, fields: dict[str, Any]):
        self.fields = fields

    def __enter__(self) -> None:
        push_scope(self.fields, self)

    def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        pop_scope(self, exc)


def bind(**kwargs: Any) -> _BindingScope:
    """Bind fields for a reusable, thread/task-local scope."""
    return _BindingScope(kwargs)
