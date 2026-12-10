"""Level gating: which calls are emitted, and that discarded calls stay cheap (TODO P5).

A call below every sink's level must be discarded before any per-record work: no
``_push``, so no field merging, no bound-context copy, no frame capture and no
exception resolution. These tests pin which records are emitted for every logger
type and level method, and that discarded calls never reach ``_push``.
"""

import json

import pytest

import loglyte
import loglyte.core
from loglyte import get_logger, logger
from loglyte.core import (
    BoundContextLogger,
    BoundLocationLogger,
    ContextLogger,
    LocationLogger,
)
from loglyte.facade import ScopedLogger
from loglyte.sinks import LEVEL_MAP, SINK

from .conftest import ListSink

#: method name -> the level it logs at
METHODS = {
    "debug": "DEBUG",
    "info": "INFO",
    "warning": "WARNING",
    "error": "ERROR",
    "exception": "ERROR",
    "critical": "CRITICAL",
}

#: dispatcher minimum -> sinks that produce it; "none" means no sinks at all
MINIMUMS = {
    "DEBUG": ["DEBUG"],
    "INFO": ["INFO"],
    "WARNING": ["WARNING", "ERROR"],
    "ERROR": ["ERROR"],
    "CRITICAL": ["CRITICAL"],
    "none": [],
}


def _decorated_log():
    captured = {}

    @logger
    def handler(log=None):
        captured["log"] = log

    handler()
    return captured["log"]


#: every way application code gets a logger, and the class that must do the work
LOGGERS = {
    "global logger": (lambda: logger, type(logger)),
    "ContextLogger": (lambda: ContextLogger("f"), ContextLogger),
    "get_logger": (lambda: get_logger("svc"), ContextLogger),
    "bound (get_logger.bind)": (lambda: get_logger("svc").bind(a=1), BoundContextLogger),
    "scoped (logger.bind)": (lambda: logger.bind(a=1), ScopedLogger),
    "location": (lambda: ContextLogger("f").with_location(), LocationLogger),
    "bound location": (
        lambda: ContextLogger("f").bind(a=1).with_location(),
        BoundLocationLogger,
    ),
    "decorator-injected log": (_decorated_log, ContextLogger),
}


def payloads(collector):
    return [json.loads(line) for line in collector.lines]


def use_minimum(dispatcher, minimum):
    sinks = [ListSink(level=level, json_mode=True) for level in MINIMUMS[minimum]]
    dispatcher.sinks = sinks
    return sinks


def emitted_levels(sinks):
    return [json.loads(line)["level"] for sink in sinks[:1] for line in sink.lines]


# -- which records are emitted ---------------------------------------------------


@pytest.mark.parametrize("kind", list(LOGGERS))
@pytest.mark.parametrize("minimum", list(MINIMUMS))
def test_each_method_emits_only_at_or_above_the_minimum(sink, minimum, kind):
    dispatcher, _ = sink
    sinks = use_minimum(dispatcher, minimum)
    log = LOGGERS[kind][0]()
    threshold = LEVEL_MAP.get(minimum, float("inf"))

    for method in METHODS:
        getattr(log, method)(f"via {method}", marker=method)
    dispatcher.flush()

    expected = [level for level in METHODS.values() if LEVEL_MAP[level] >= threshold]
    assert emitted_levels(sinks) == expected
    for level in METHODS.values():
        assert log.is_enabled_for(level) is (LEVEL_MAP[level] >= threshold)


@pytest.mark.parametrize("kind", ["bound (get_logger.bind)", "scoped (logger.bind)"])
def test_emitted_records_still_carry_bound_and_call_fields(sink, kind):
    dispatcher, _ = sink
    (collector,) = use_minimum(dispatcher, "INFO")
    log = LOGGERS[kind][0]()
    with logger.bind(ctx="c"):
        log.debug("dropped", x=1)
        log.info("kept", x=2)
    dispatcher.flush()

    (entry,) = payloads(collector)
    assert entry["message"] == "kept"
    assert (entry["a"], entry["x"], entry["ctx"]) == (1, 2, "c")


# -- discarded calls do no per-record work ---------------------------------------


@pytest.mark.parametrize("kind", list(LOGGERS))
@pytest.mark.parametrize("minimum", list(MINIMUMS))
def test_only_calls_at_or_above_the_minimum_reach_push(sink, monkeypatch, minimum, kind):
    """Every method is gated at exactly its own level, before ``_push``."""
    dispatcher, _ = sink
    use_minimum(dispatcher, minimum)
    factory, cls = LOGGERS[kind]
    log = factory()
    threshold = LEVEL_MAP.get(minimum, float("inf"))
    calls = []
    original = cls._push

    def counting_push(self, level, *args, **kwargs):
        calls.append(level)
        return original(self, level, *args, **kwargs)

    monkeypatch.setattr(cls, "_push", counting_push)
    for method in METHODS:
        getattr(log, method)("message", x=1, exc_info=True)

    assert calls == [level for level in METHODS.values() if LEVEL_MAP[level] >= threshold]


def test_no_sinks_discards_even_critical(sink, monkeypatch):
    dispatcher, _ = sink
    use_minimum(dispatcher, "none")
    calls = []
    monkeypatch.setattr(ContextLogger, "_push", lambda self, level, *a, **k: calls.append(level))
    logger.critical("nobody is listening")
    logger.exception("nobody is listening")
    assert calls == []


# -- gating follows configuration changes immediately ----------------------------


def test_changing_sinks_changes_gating_immediately(sink):
    dispatcher, _ = sink
    # Setting ``sinks`` directly does not drain the buffer (``configure()`` does), so
    # flush after each phase to deliver its records to that phase's sinks.
    quiet = use_minimum(dispatcher, "INFO")
    logger.debug("first")
    dispatcher.flush()
    loud = use_minimum(dispatcher, "DEBUG")
    logger.debug("second")
    dispatcher.flush()
    use_minimum(dispatcher, "none")
    logger.critical("third")
    dispatcher.flush()

    assert quiet[0].lines == []
    assert [json.loads(line)["message"] for line in loud[0].lines] == ["second"]


def test_configure_changes_gating_for_the_global_logger(monkeypatch):
    """End to end through the public ``configure()`` and the real global dispatcher."""
    monkeypatch.setattr(loglyte.core, "SINK", SINK)
    original_sinks, original_interval = SINK.sinks, SINK.flush_interval
    collector = ListSink(level="DEBUG", json_mode=True)
    try:
        loglyte.configure([collector], flush_interval=0)
        logger.debug("debug on")
        loglyte.configure([ListSink(level="ERROR")], flush_interval=0)
        logger.debug("debug off")
        SINK.flush()
    finally:
        loglyte.configure(original_sinks, flush_interval=original_interval)
    assert [json.loads(line)["message"] for line in collector.lines] == ["debug on"]


# -- the dispatcher's minimum level ----------------------------------------------


@pytest.mark.parametrize("minimum", list(MINIMUMS))
def test_dispatcher_exposes_its_minimum_level(dispatcher, minimum):
    use_minimum(dispatcher, minimum)
    if minimum == "none":
        assert dispatcher.min_level > LEVEL_MAP["CRITICAL"]
    else:
        assert dispatcher.min_level == LEVEL_MAP[minimum]
