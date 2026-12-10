"""Gzip rotation with several unlocked writers: the last writer out compresses (B6).

Without ``process_safe``, several loglyte writers can share one log. When one of
them rotates it, the others may still be pointed at the renamed file, and in 1.x and
2.0 the rotating writer compressed and deleted that file at once. A record the others
wrote to it afterwards went to a file nobody could reach.

The fix keeps track of who is still pointed at a file, using the operating system's
file locks as shared state:

* a writer holds a shared lock on the log for as long as its handle points at it
  (taken once, when it opens the file, so batches pay nothing);
* a rotated file is compressed only when nobody holds it: the rotating writer
  compresses it straight away if it can, otherwise the last writer to let go does;
* the kernel drops a dead process's locks, so a crashed writer never blocks this.

Only loglyte writers take part. A program outside loglyte that appends to the log
is not tracked (documented limitation).

These tests use two ``FileSink`` objects in one process to stand for two processes:
each has its own open file, and file locks treat separate opens exactly as they
treat separate processes. ``test_unlocked_gzip_processes_lose_nothing`` checks the
same promise with real processes.
"""

import gzip
import multiprocessing
import os
import re
import time

import pytest

from loglyte.sinks import FileSink

pytestmark = pytest.mark.skipif(
    os.name == "nt", reason="writer tracking uses POSIX file locks; Windows keeps 1.x behaviour"
)

ARCHIVE = re.compile(r"app\.log\.\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}\.[0-9a-f]{8}")
ARCHIVE_GZ = re.compile(ARCHIVE.pattern + r"\.gz")


def record(msg):
    return (1700000000.0, "INFO", "f", msg, {}, 1)


def gzip_sink(path, **kwargs):
    settings = {"level": "INFO", "max_bytes": 100, "retention_count": None, "compression": "gzip"}
    return FileSink(str(path), **{**settings, **kwargs})


def plain_archives(directory):
    return sorted(p for p in directory.iterdir() if ARCHIVE.fullmatch(p.name))


def gz_archives(directory):
    return sorted(p for p in directory.iterdir() if ARCHIVE_GZ.fullmatch(p.name))


def read_any(path):
    opener = gzip.open if path.name.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as file:
        return file.read()


def everything_written(directory):
    return "".join(read_any(p) for p in sorted(directory.iterdir()) if not p.name.endswith(".lock"))


def messages(text):
    return [line.rsplit(": ", 1)[1] for line in text.splitlines() if ": " in line]


def _age(path, seconds_old):
    when = time.time() - seconds_old
    os.utime(path, (when, when))


def attached_writer_and_rotation(tmp_path):
    """Writer B holds the log; writer A then rotates it. Returns (A, B)."""
    path = tmp_path / "app.log"
    # B's own size limit is far away: in the race being modelled, B checked the file
    # while it was still small. A sees it over its limit and rotates.
    b = gzip_sink(path, max_bytes=1_000_000)
    a = gzip_sink(path)
    b.write_batch([record("b-first " + "y" * 150)])
    a.write_batch([record("a-rotates")])
    return a, b


# -- the promise ---------------------------------------------------------------


def test_a_record_written_by_a_writer_still_attached_during_rotation_is_kept(tmp_path, monkeypatch):
    """Replaces the B6 xfail. Writer B checks the log, writer A rotates it, then B's
    write lands -- in the file A just renamed. A must not have compressed and
    deleted that file underneath B; B's record must survive and end up compressed."""
    path = tmp_path / "app.log"
    b = gzip_sink(path, max_bytes=1_000_000)
    a = gzip_sink(path)
    b.write_batch([record("b-first " + "y" * 150)])

    real_stat = FileSink._stat_log
    rotated = []

    def b_checks_then_a_rotates(self):
        result = real_stat(self)
        if self is b and not rotated:
            rotated.append(True)
            a.write_batch([record("a-rotates")])  # another process rotates right now
        return result

    monkeypatch.setattr(FileSink, "_stat_log", b_checks_then_a_rotates)
    b.write_batch([record("b-late")])
    monkeypatch.undo()
    b.close()
    a.close()

    written = messages(everything_written(tmp_path))
    assert "b-late" in written, "a record written while B was still attached was lost"
    assert sorted(written) == sorted(["b-first " + "y" * 150, "a-rotates", "b-late"])
    assert [p for p in plain_archives(tmp_path) if p.stat().st_size] == [], (
        "records were left in an uncompressed archive after every writer closed"
    )


def test_a_rotated_file_is_not_compressed_while_another_writer_is_attached(tmp_path):
    a, b = attached_writer_and_rotation(tmp_path)

    waiting = plain_archives(tmp_path)
    assert len(waiting) == 1, "the rotated file was compressed while B still held it"
    assert "b-first" in waiting[0].read_text()
    assert all(read_any(p) == "" for p in gz_archives(tmp_path))
    a.close()
    b.close()


def test_the_last_writer_to_leave_compresses_the_file(tmp_path):
    """B notices the rotation on its next batch, moves to the new file, and -- being
    the last one pointed at the old file -- compresses it."""
    a, b = attached_writer_and_rotation(tmp_path)
    assert plain_archives(tmp_path), "precondition: the archive waits for B"

    b.write_batch([record("b-next")])

    assert plain_archives(tmp_path) == [], "the last writer out did not compress"
    compressed = "".join(read_any(p) for p in gz_archives(tmp_path))
    assert "b-first" in compressed
    assert "b-next" in (tmp_path / "app.log").read_text()
    a.close()
    b.close()


def test_closing_the_last_writer_compresses_the_file(tmp_path):
    """A writer that stops logging lets go when it is closed (the dispatcher closes
    sinks when it stops, including at interpreter exit)."""
    a, b = attached_writer_and_rotation(tmp_path)
    assert plain_archives(tmp_path), "precondition: the archive waits for B"

    b.close()

    assert plain_archives(tmp_path) == []
    assert "b-first" in "".join(read_any(p) for p in gz_archives(tmp_path))
    a.close()


def test_a_single_writer_still_compresses_at_rotation(tmp_path):
    """Guard: with nobody else attached, nothing changes -- the rotating writer is
    the last one out and compresses immediately."""
    sink = gzip_sink(tmp_path / "app.log")
    sink.write_batch([record("first " + "y" * 150)])
    sink.write_batch([record("second")])

    assert plain_archives(tmp_path) == []
    assert "first" in "".join(read_any(p) for p in gz_archives(tmp_path))
    sink.close()


def _write_then_die(path):
    sink = gzip_sink(path)
    sink.write_batch([record("from a process that crashed " + "y" * 150)])
    os._exit(0)  # no close(), no atexit: the file is still open when the process dies


def test_a_writer_that_died_does_not_hold_up_compression(tmp_path):
    """Guard: the shared state must clean itself up. A crashed writer never says it
    is done, but the kernel drops its locks when it dies."""
    path = tmp_path / "app.log"
    child = multiprocessing.get_context("spawn").Process(target=_write_then_die, args=(str(path),))
    child.start()
    child.join(timeout=30)
    assert child.exitcode == 0

    sink = gzip_sink(path)
    sink.write_batch([record("rotates")])

    assert plain_archives(tmp_path) == [], "a dead writer blocked compression"
    assert "crashed" in "".join(read_any(p) for p in gz_archives(tmp_path))
    sink.close()


# -- retention and leftovers ---------------------------------------------------


def test_retention_does_not_delete_an_archive_a_writer_is_attached_to(tmp_path):
    """Retention deletes old archives on purpose, but never one a writer is still
    writing to: its records would vanish the same way."""
    path = tmp_path / "app.log"
    b = gzip_sink(path, max_bytes=1_000_000)
    a = gzip_sink(path, retention_count=0)
    b.write_batch([record("b-first " + "y" * 150)])
    a.write_batch([record("a-rotates")])

    assert [p for p in plain_archives(tmp_path) if "b-first" in p.read_text()], (
        "retention deleted an archive B was still attached to"
    )
    b.close()
    assert "b-first" in "".join(read_any(p) for p in gz_archives(tmp_path))
    a.close()


def test_an_uncompressed_leftover_is_compressed_by_the_next_rotation(tmp_path):
    """An archive can be left uncompressed: its last writer was killed, or a
    compression was interrupted (leaving a partial .gz). The next rotation, by any
    writer, finishes the job."""
    leftover = tmp_path / "app.log.2020-01-01_00-00-00.deadbeef"
    leftover.write_text("[INFO] f: stranded\n")
    (tmp_path / f"{leftover.name}.gz").write_bytes(b"\x1f\x8b partial")
    _age(leftover, 3600)

    sink = gzip_sink(tmp_path / "app.log")
    sink.write_batch([record("first " + "y" * 150)])
    sink.write_batch([record("rotates")])

    assert not leftover.exists(), "the leftover was not compressed"
    assert read_any(tmp_path / f"{leftover.name}.gz") == "[INFO] f: stranded\n"
    sink.close()


def test_rotating_a_file_with_nothing_in_it_leaves_no_archive(tmp_path):
    """A writer deciding on a slightly stale view can rotate a file another process
    has only just created, before anything was written to it. That archive holds no
    records; it must not be left behind as an empty file."""
    path = tmp_path / "app.log"
    path.touch()  # just created by another writer, nothing written yet
    sink = gzip_sink(path, max_bytes=0, rotation_seconds=0)

    sink.write_batch([record("after")])

    assert sorted(p.name for p in tmp_path.iterdir()) == ["app.log"], (
        "rotating an empty file left an archive with no records in it"
    )
    assert path.read_text() == "[INFO] f: after\n"
    sink.close()


def test_a_writer_that_lost_the_race_to_register_clears_the_empty_archive(tmp_path, monkeypatch):
    """Writer W opens the log and registers, but before W confirms the file is still
    the log, R rotates it -- while it is still empty. R cannot clear it (W is
    attached for that instant). W then sees the rotation and lets go: W knows that
    file *was* the log, so it is an archive, not a reserved name, and W clears it."""
    import fcntl

    path = tmp_path / "app.log"
    path.touch()  # just created by W's open, nothing written yet
    w = gzip_sink(path, max_bytes=1_000_000)
    r = gzip_sink(path, max_bytes=0, rotation_seconds=0)  # rotates on every batch

    real_flock = fcntl.flock
    fired = []

    def register_then_rotation_elsewhere(fd, operation):
        real_flock(fd, operation)
        if operation == fcntl.LOCK_SH | fcntl.LOCK_NB and not fired:
            fired.append(True)
            r.write_batch([record("r-rotates")])  # W is attached, but unconfirmed

    monkeypatch.setattr(fcntl, "flock", register_then_rotation_elsewhere)
    w.write_batch([record("w-first")])
    monkeypatch.undo()

    assert fired, "precondition: the rotation happened while W was registering"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["app.log"], (
        "an empty archive was left behind"
    )
    assert sorted(messages(path.read_text())) == ["r-rotates", "w-first"]
    w.close()
    r.close()


def test_an_old_empty_archive_is_cleared_away(tmp_path):
    """An empty uncompressed archive can be left when the rotating writer could not
    clear it at once. Once it is old it is certainly not a name reserved for a
    rotation in progress (those exist for microseconds), so any sweep removes it."""
    stale = tmp_path / "app.log.2020-01-01_00-00-00.0badf00d"
    stale.touch()
    _age(stale, 3600)

    sink = gzip_sink(tmp_path / "app.log")
    sink.write_batch([record("first " + "y" * 150)])
    sink.write_batch([record("rotates")])

    assert not stale.exists(), "an old, empty archive was left behind"
    sink.close()


def test_a_fresh_empty_archive_is_left_alone(tmp_path):
    """Guard: a fresh empty archive may be a name another writer has just reserved
    for a rotation it is about to make. Removing it could race that rename."""
    reserved = tmp_path / "app.log.2020-01-01_00-00-00.5eed5eed"
    reserved.touch()

    sink = gzip_sink(tmp_path / "app.log")
    sink.write_batch([record("first " + "y" * 150)])
    sink.write_batch([record("rotates")])

    assert reserved.exists()
    sink.close()


# -- cost ----------------------------------------------------------------------


@pytest.fixture
def flock_calls(monkeypatch):
    import fcntl

    calls = []
    real_flock = fcntl.flock

    def counting_flock(fd, operation):
        calls.append(operation)
        return real_flock(fd, operation)

    monkeypatch.setattr(fcntl, "flock", counting_flock)
    return calls


def test_a_writer_registers_once_per_file_not_once_per_batch(tmp_path, flock_calls):
    """The tracking is taken when a writer opens the file and lasts as long as the
    handle; batches pay nothing."""
    sink = gzip_sink(tmp_path / "app.log", max_bytes=0)

    sink.write_batch([record("first")])
    after_open = len(flock_calls)
    for i in range(20):
        sink.write_batch([record(f"m{i}")])

    assert after_open == 1, "opening the log must register this writer with a shared lock"
    assert len(flock_calls) == after_open, "a batch took a lock"
    sink.close()


def test_sinks_without_gzip_are_not_tracked(tmp_path, flock_calls):
    """Guard: without compression nothing is deleted after a rotation, so late
    writes already follow the renamed file. No tracking, no cost."""
    sink = FileSink(str(tmp_path / "app.log"), level="INFO", max_bytes=100, retention_count=None)
    sink.write_batch([record("first " + "y" * 150)])
    sink.write_batch([record("rotates")])

    assert flock_calls == []
    sink.close()


def test_a_filesystem_without_file_locks_falls_back_to_compressing_at_once(
    tmp_path, monkeypatch, capsys
):
    """Some filesystems (certain FUSE or network mounts) refuse flock. A gzip sink
    must keep working there, as it did before writer tracking existed: it stops
    tracking and compresses at rotation, without failing any batch."""
    import errno
    import fcntl

    def no_locks_here(fd, operation):
        raise OSError(errno.ENOLCK, "No locks available")

    monkeypatch.setattr(fcntl, "flock", no_locks_here)
    sink = gzip_sink(tmp_path / "app.log")
    sink.write_batch([record("first " + "y" * 150)])
    sink.write_batch([record("rotates")])
    sink.close()

    assert plain_archives(tmp_path) == []
    assert "first" in "".join(read_any(p) for p in gz_archives(tmp_path))
    assert "rotates" in (tmp_path / "app.log").read_text()
    assert "internal error" not in capsys.readouterr().err


# -- with real processes -------------------------------------------------------


def _write_records(path, prefix, start, batches):
    sink = gzip_sink(path)
    start.wait()
    for number in range(batches):
        sink.write_batch([record(f"{prefix}-{number}")])
    sink.close()  # what the dispatcher does when it stops


def test_unlocked_gzip_processes_lose_nothing(tmp_path):
    """Six processes, one gzip log, a rotation every couple of records, no
    process_safe. Before the fix this lost records in 12 of 12 runs at this load."""
    writers, batches = 6, 60
    context = multiprocessing.get_context("spawn")
    start = context.Barrier(writers)
    processes = [
        context.Process(
            target=_write_records, args=(str(tmp_path / "app.log"), f"w{i}", start, batches)
        )
        for i in range(writers)
    ]
    for process in processes:
        process.start()
    for process in processes:
        process.join(timeout=60)

    assert [p.exitcode for p in processes] == [0] * writers
    written = messages(everything_written(tmp_path))
    expected = {f"w{i}-{n}" for i in range(writers) for n in range(batches)}
    assert sorted(expected - set(written)) == [], "records were lost"
    assert len(written) == len(set(written)), "records were duplicated"
    assert [p.name for p in plain_archives(tmp_path) if p.stat().st_size] == [], (
        "records were left uncompressed after every writer closed"
    )


def test_exhausted_registration_retries_report_failure_instead_of_losing_a_record(
    tmp_path, monkeypatch
):
    """Every attempted open loses the rotation race before it can register."""
    path = tmp_path / "app.log"
    sink = gzip_sink(path)
    attempts = []

    def rotated_before_registration(self, handle, info):
        attempts.append(handle)
        # The unregistered file can already have been compressed and removed.
        path.unlink()
        return False

    monkeypatch.setattr(FileSink, "_register", rotated_before_registration)
    try:
        with pytest.raises(OSError, match="register"):
            sink.write_batch([record("must not silently disappear")])
        assert attempts and all(handle.closed for handle in attempts)
        assert sink._handle is None
    finally:
        sink.close()
