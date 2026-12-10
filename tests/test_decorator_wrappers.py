"""Behaviour of the wrappers built by ``@logger``, ``@logger.critical`` and ``catch()``.

The matrix pins down what every decorator form does, sync and async, with and without
``bind``, for a call that returns and a call that raises. It guards the wrappers'
fast paths (TODO P3): a decorator without ``bind`` enters no context scope at all.
"""

import asyncio
import inspect
import json

import pytest

from loglyte import catch, logger
from loglyte.context import _LOG_CONTEXT, get_context
from loglyte.core import ContextLogger


def payloads(collector):
    return [json.loads(line) for line in collector.lines]


# name -> (decorator factory, binds "user", catches ValueError, suppresses it)
KINDS = {
    "logger": (lambda: logger, False, False, False),
    "logger(bind)": (lambda: logger(bind=("user",)), True, False, False),
    "critical": (lambda: logger.critical, False, True, False),
    "critical(bind)": (lambda: logger.critical(bind=("user",)), True, True, False),
    "catch(reraise=False)": (lambda: catch(reraise=False), False, True, True),
    "catch()": (lambda: catch(), False, True, False),
    "catch(KeyError)": (lambda: catch(KeyError, reraise=False), False, False, False),
}


def build(kind, is_async, fail):
    """A decorated function that logs, checks its context, then returns or raises."""
    decorator = KINDS[kind][0]()
    seen = {}

    def body(user, log):
        seen["context"] = get_context()
        seen["log"] = log
        logger.info("inside", marker="inside")
        if fail:
            raise ValueError("boom")
        return f"result-{user}"

    if is_async:

        async def target(user, log=None):
            await asyncio.sleep(0)
            return body(user, log)

    else:

        def target(user, log=None):
            return body(user, log)

    return decorator(target), seen


def call(fn, is_async, *args, **kwargs):
    if is_async:
        return asyncio.run(fn(*args, **kwargs))
    return fn(*args, **kwargs)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("fail", [False, True], ids=["returns", "raises"])
@pytest.mark.parametrize("kind", list(KINDS))
def test_decorator_behaviour_matrix(sink, kind, fail, is_async):
    dispatcher, collector = sink
    _, binds, catches, suppresses = KINDS[kind]
    fn, seen = build(kind, is_async, fail)

    with logger.bind(outer=1):
        if fail and not suppresses:
            with pytest.raises(ValueError, match="boom"):
                call(fn, is_async, "u1")
        else:
            result = call(fn, is_async, "u1")
            assert result == (None if fail else "result-u1")
        # The wrapper always leaves the caller's context exactly as it found it.
        assert get_context() == {"outer": 1}
    assert get_context() == {}
    dispatcher.flush()

    expected_inside = {"outer": 1, "user": "u1"} if binds else {"outer": 1}
    assert seen["context"] == expected_inside
    assert isinstance(seen["log"], ContextLogger)

    records = payloads(collector)
    inside = [r for r in records if r.get("marker") == "inside"]
    assert len(inside) == 1
    assert inside[0]["outer"] == 1
    assert ("user" in inside[0]) is binds

    errors = [r for r in records if "exception_type" in r]
    if fail and catches:
        assert len(errors) == 1
        error = errors[0]
        assert error["level"] == "CRITICAL"
        assert error["exception_type"] == "ValueError"
        assert error["logger"].endswith("target")
        assert error["outer"] == 1
        assert ("user" in error) is binds
    else:
        assert errors == []


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("kind", list(KINDS))
def test_injected_log_names_the_function_and_an_explicit_log_wins(kind, is_async):
    fn, seen = build(kind, is_async, fail=False)
    call(fn, is_async, "u1")
    assert seen["log"]._func_name.endswith("target")

    mine = ContextLogger("mine")
    call(fn, is_async, "u1", log=mine)
    assert seen["log"] is mine


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_bind_uses_defaults_and_keyword_arguments(is_async):
    seen = {}

    if is_async:

        @logger(bind=("user", "region"))
        async def target(user, region="eu"):
            seen["context"] = get_context()

    else:

        @logger(bind=("user", "region"))
        def target(user, region="eu"):
            seen["context"] = get_context()

    call(target, is_async, user="u1")
    assert seen["context"] == {"user": "u1", "region": "eu"}
    call(target, is_async, "u2", region="us")
    assert seen["context"] == {"user": "u2", "region": "us"}


@pytest.mark.parametrize("kind", list(KINDS))
def test_wrapper_keeps_identity_and_coroutine_nature(kind):
    for is_async in (False, True):
        fn, _ = build(kind, is_async, fail=False)
        assert fn.__name__ == "target"
        assert fn.__wrapped__.__name__ == "target"
        assert inspect.iscoroutinefunction(fn) is is_async


# -- P3: no context scope unless the decorator binds arguments -------------------


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("kind", list(KINDS))
def test_only_binding_decorators_enter_a_context_scope(kind, is_async):
    binds = KINDS[kind][1]
    frames = {}

    if is_async:

        async def target(user):
            frames["inside"] = _LOG_CONTEXT.get()

    else:

        def target(user):
            frames["inside"] = _LOG_CONTEXT.get()

    fn = KINDS[kind][0]()(target)
    with logger.bind(outer=1):
        frames["outside"] = _LOG_CONTEXT.get()
        call(fn, is_async, "u1")

    if binds:
        assert frames["inside"] is not frames["outside"]
        assert frames["inside"].parent is frames["outside"]
    else:
        assert frames["inside"] is frames["outside"]


def test_class_decorator_methods_enter_no_scope_without_bind():
    frames = {}

    @logger
    class Service:
        def handle(self):
            frames["instance"] = _LOG_CONTEXT.get()

        @staticmethod
        def static():
            frames["static"] = _LOG_CONTEXT.get()

        @classmethod
        def klass(cls):
            frames["class"] = _LOG_CONTEXT.get()

    with logger.bind(outer=1):
        outside = _LOG_CONTEXT.get()
        Service().handle()
        Service.static()
        Service.klass()
    assert frames == {"instance": outside, "static": outside, "class": outside}
