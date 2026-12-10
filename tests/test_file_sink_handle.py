"""FileSink keeps its log file open between batches (TODO.md P7).

Opening and closing the file on every batch cost an open, a close and the checks
``open()`` makes, each a system call that also hands the GIL to another thread. The
file now stays open. These tests pin the cases where it must be reopened: whenever
the path no longer names the file we hold, in a forked child, after a failed
write, and never held at all between batches when several processes share the file.
"""

import gc
import json
import os
import warnings

import pytest

import loglyte.sinks
from loglyte.sinks import DispatcherSink, FileSink, configure


def record(msg="hello", level="INFO"):
    return (1700000000.0, level, "f", msg, {}, 1)


@pytest.fixture
def opens(monkeypatch):
    """Count how many times loglyte opens a log file."""
    calls = []
    real_open = open

    def counting_open(path, *args, **kwargs):
        calls.append(os.fspath(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(loglyte.sinks, "open", counting_open, raising=False)
    return calls


def test_the_file_is_opened_once_for_many_batches(tmp_path, opens):
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=0)

    for i in range(20):
        sink.write_batch([record(f"m{i}")])

    assert opens == [str(path)], "the log file was reopened for every batch"
    assert path.read_text().splitlines() == [f"[INFO] f: m{i}" for i in range(20)]
    sink.close()


def test_each_batch_is_on_disk_when_write_batch_returns(tmp_path):
    """Keeping the file open must not mean keeping records in a Python buffer: a
    crash after write_batch returns must not lose what it wrote."""
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO")

    sink.write_batch([record("durable")])

    with open(path, encoding="utf-8") as reader:  # a separate file description
        assert "durable" in reader.read()
    sink.close()


def test_a_log_renamed_away_is_followed_by_a_new_file(tmp_path):
    """logrotate (without copytruncate) renames the file and expects the writer to
    start a new one; records must not keep flowing into the renamed file."""
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=0)
    sink.write_batch([record("before logrotate")])

    os.rename(path, tmp_path / "app.log.1")
    sink.write_batch([record("after logrotate")])

    assert (tmp_path / "app.log.1").read_text() == "[INFO] f: before logrotate\n"
    assert path.read_text() == "[INFO] f: after logrotate\n"
    sink.close()


def test_a_deleted_log_is_recreated(tmp_path):
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=0)
    sink.write_batch([record("first")])

    os.remove(path)
    sink.write_batch([record("second")])

    assert path.read_text() == "[INFO] f: second\n"
    sink.close()


def test_rotation_moves_on_to_the_new_file(tmp_path, opens):
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=50, retention_count=None)

    sink.write_batch([record("x" * 60)])  # creates the file
    sink.write_batch([record("rotates first")])  # over max_bytes: rotate, then write

    assert len(opens) == 2
    assert path.read_text() == "[INFO] f: rotates first\n"
    archives = [p for p in tmp_path.iterdir() if p.name != "app.log"]
    assert len(archives) == 1 and "x" * 60 in archives[0].read_text()
    sink.close()


def test_a_forked_child_reopens_instead_of_sharing_the_parents_stream(tmp_path, monkeypatch):
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=0)
    sink.write_batch([record("parent")])
    parents_handle = sink._handle

    monkeypatch.setattr(os, "getpid", lambda: -1)  # as seen from a forked child
    sink.write_batch([record("child")])

    assert sink._handle is not parents_handle
    assert parents_handle.closed
    assert path.read_text().splitlines() == ["[INFO] f: parent", "[INFO] f: child"]
    sink.close()


def test_a_failed_write_reopens_on_the_next_batch(tmp_path, capsys):
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=0)
    sink.write_batch([record("before")])

    class FullDisk:
        def __init__(self, real):
            self.real = real

        def write(self, payload):
            raise OSError(28, "No space left on device")

        def close(self):
            self.real.close()

    sink._handle = FullDisk(sink._handle)
    with pytest.raises(OSError):
        sink.write_batch([record("lost to a full disk")])
    assert sink._handle is None, "a handle that failed a write was kept"

    sink.write_batch([record("after")])
    assert path.read_text().splitlines() == ["[INFO] f: before", "[INFO] f: after"]
    sink.close()


def test_a_process_safe_sink_does_not_hold_the_file_between_batches(tmp_path, opens):
    """Several processes share the file; on Windows a file held open by one of them
    cannot be rotated by another. Process-safe sinks keep 1.x behaviour."""
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", process_safe=True)

    for i in range(3):
        sink.write_batch([record(f"m{i}")])

    assert sink._handle is None
    assert opens.count(str(path)) == 3


def test_close_releases_the_file_and_the_sink_stays_usable(tmp_path):
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO")
    sink.write_batch([record("first")])
    handle = sink._handle

    sink.close()
    assert handle.closed

    sink.write_batch([record("second")])
    assert path.read_text().splitlines() == ["[INFO] f: first", "[INFO] f: second"]
    sink.close()


def test_a_discarded_sink_does_not_leak_an_open_file(tmp_path):
    """A dropped sink must close its file itself; otherwise the garbage collector
    does it later, with a ResourceWarning."""
    sink = FileSink(str(tmp_path / "app.log"), level="INFO")
    sink.write_batch([record("m")])

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        del sink
        gc.collect()

    assert [w for w in caught if issubclass(w.category, ResourceWarning)] == []


def test_the_dispatcher_closes_sinks_it_replaces(monkeypatch, tmp_path):
    d = DispatcherSink(flush_interval=0)
    monkeypatch.setattr("loglyte.sinks.SINK", d)
    old = FileSink(str(tmp_path / "old.log"), level="INFO")
    d.sinks = [old]
    d.push("INFO", "to the old file", "f")
    d.flush()
    assert old._handle is not None

    configure(sinks=[FileSink(str(tmp_path / "new.log"), level="INFO")])

    assert old._handle is None, "a replaced sink kept its file open"
    assert (tmp_path / "old.log").read_text() == "[INFO] f: to the old file\n"
    d.stop()


def test_stopping_the_dispatcher_closes_its_files(tmp_path):
    d = DispatcherSink(flush_interval=0.01)
    sink = FileSink(str(tmp_path / "app.log"), level="INFO")
    d.sinks = [sink]
    d.push("INFO", "m", "f")
    d.flush()

    assert d.stop() is True
    assert sink._handle is None


def test_rendering_does_not_build_a_json_encoder_per_record(monkeypatch):
    """``json.dumps(..., default=str)`` constructs a JSONEncoder on every call: once
    per record for JSON and once per field for logfmt. Rendering must reuse one."""
    built = []
    real_init = json.JSONEncoder.__init__

    def counting_init(self, *args, **kwargs):
        built.append(1)
        real_init(self, *args, **kwargs)

    monkeypatch.setattr(json.JSONEncoder, "__init__", counting_init)
    items = [(1700000000.0, "INFO", "f", f"m{i}", {"i": i, "user": "ada"}, i) for i in range(50)]

    json_sink = loglyte.sinks.StdoutSink(level="INFO", json_mode=True)
    logfmt_sink = loglyte.sinks.StdoutSink(level="INFO", render_mode="logfmt")
    json_sink._render(items)
    logfmt_sink._render(items)

    assert built == []


def test_the_shared_encoder_renders_exactly_what_json_dumps_did():
    """Guard for the swap: same output, including the str() fallback."""

    class Opaque:
        def __str__(self):
            return "opaque-value"

    payload = {"timestamp": 1.5, "message": "caf\u00e9", "n": None, "o": Opaque(), "f": 0.1}
    assert loglyte.sinks._encode_json(payload) == json.dumps(payload, default=str)


def test_a_log_truncated_in_place_is_appended_to_at_its_new_end(tmp_path):
    """logrotate's copytruncate empties the file under the writer. The handle is in
    append mode, so the next batch lands at the start of the emptied file rather than
    at the old offset (which would leave a run of NUL bytes before it)."""
    path = tmp_path / "app.log"
    sink = FileSink(str(path), level="INFO", max_bytes=0)
    sink.write_batch([record("before copytruncate")])

    os.truncate(path, 0)
    sink.write_batch([record("after copytruncate")])

    # Text mode writes the platform's line ending; NULs from a stale offset would
    # still show up here.
    assert path.read_bytes() == f"[INFO] f: after copytruncate{os.linesep}".encode()
    sink.close()


def test_preparing_to_fork_leaves_file_sinks_open(tmp_path, monkeypatch):
    """The fork hook stops the writer thread but must not close file sinks: with
    gzip, closing sweeps and may compress archives, which has no place in front of
    fork(). A child reopens its files itself (see the forked-child test above)."""
    closed = []
    monkeypatch.setattr(FileSink, "close", lambda self: closed.append(self))
    d = DispatcherSink(flush_interval=0.01)
    sink = FileSink(str(tmp_path / "app.log"), level="INFO", compression="gzip")
    d.sinks = [sink]
    d.push("INFO", "m", "f")
    d.flush()

    d._before_fork()
    try:
        assert closed == [], "the fork hook closed a sink"
        assert d._worker is None, "the fork hook must still stop the writer thread"
    finally:
        d._after_fork_in_parent()
        monkeypatch.undo()
        d.stop()


def test_a_failure_right_after_opening_does_not_leak_the_file(tmp_path, monkeypatch):
    """If anything between open() and keeping the handle fails (fstat, registering as
    a writer), the file must be closed there and then. Otherwise it is closed by the
    garbage collector at some later point, with a ResourceWarning that lands on
    whatever happens to be running -- in the test suite, an unrelated test."""
    sink = FileSink(str(tmp_path / "app.log"), level="INFO")
    real_fstat = os.fstat

    def fstat_fails_once(fd):
        monkeypatch.setattr(os, "fstat", real_fstat)
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(os, "fstat", fstat_fails_once)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(OSError):
            sink.write_batch([record("m")])
        gc.collect()

    assert [w for w in caught if issubclass(w.category, ResourceWarning)] == []
    sink.write_batch([record("after")])  # and the sink recovers
    assert "after" in (tmp_path / "app.log").read_text()
    sink.close()
