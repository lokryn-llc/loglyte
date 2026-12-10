from __future__ import annotations

import atexit
import contextlib
import gzip
import json
import math
import os
import random
import re
import shutil
import sys
import threading
import time
import traceback
import weakref
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from typing import Any

try:  # pragma: no cover - Windows is covered in CI, Unix locally
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

try:  # pragma: no cover - Unix locally
    import msvcrt
except ImportError:  # pragma: no cover
    msvcrt = None  # type: ignore[assignment]

LEVEL_MAP = {
    "DEBUG": 10,
    "INFO": 20,
    "WARNING": 30,
    "ERROR": 40,
    "CRITICAL": 50,
}

_OVERFLOW_POLICIES = frozenset({"block", "drop_oldest", "drop_newest"})

#: Longest single wait for a blocked producer or a flush() caller before it
#: re-checks that the worker it is waiting on still exists. Wake-ups are
#: notification-driven; this only bounds the damage of a worker that vanished.
_WAIT_SLICE = 0.1

#: Smallest batch the writer hands a sink while working through a backlog.
_MIN_BATCH = 1000

#: A rotated log is ``<log path>.<timestamp>.<token>``, plus ``.gz`` when compressed.
#: The timestamp keeps a directory listing readable and sorted; the token makes the
#: name unique, since ``strftime`` cannot distinguish two rotations in one second.
_ROTATION_STAMP = "%Y-%m-%d_%H-%M-%S"
_ROTATION_TOKEN_BYTES = 4
_ROTATION_CLAIM_ATTEMPTS = 8

#: How often a writer retries opening the log when it keeps being rotated away between
#: the open and registering as a writer. Exhaustion reports a retryable sink failure.
_OPEN_ATTEMPTS = 8

#: An empty, uncompressed archive younger than this may be a name a rotation has just
#: reserved and is about to rename the log onto; only older ones are cleared away.
#: Reserved names exist for microseconds, so a minute is a wide margin.
_EMPTY_ARCHIVE_GRACE = 60.0

#: Matches the names above, and the ``<timestamp>[.<counter>]`` form written before
#: tokens existed, so archives from an older loglyte are still pruned after an upgrade.
#: Anchored and fully specified: an operator's ``app.log.backup`` must never match.
_ROTATED_SUFFIX = (
    r"\.\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}"  # timestamp
    r"(?:\.[0-9a-f]{1,8})?"  # token, or a legacy counter
    r"(?:\.gz)?"  # compressed, or a leftover pair from an interrupted compression
)
_FILE_LOCKS: weakref.WeakValueDictionary[str, threading.Lock] = weakref.WeakValueDictionary()
_FILE_LOCKS_LOCK = threading.Lock()

#: Sentinel meaning "no sink will ever accept a record", used when no sinks are configured.
_LEVEL_NEVER = 1 << 30

#: Fields the formatter owns. A user-supplied ``extra`` key that collides with one of
#: these is emitted under ``extra_<key>`` rather than silently overwriting it.
_RESERVED_FIELDS = frozenset({"timestamp", "level", "logger", "message", "seq"})

#: A log record: ``(timestamp, level, logger, message, extra, seq)``.
#:
#: ``seq`` is assigned by the dispatcher as the record is accepted and is the
#: authority on order; the timestamp is the wall clock as measured, which can step
#: backwards. Records built by hand (tests, custom bridges) may omit ``seq``; they
#: render exactly as before, without it.
Record = (
    tuple[float, str, str, str, dict[str, Any], int] | tuple[float, str, str, str, dict[str, Any]]
)
Renderer = Callable[[float, str, str, str, dict[str, Any]], str]
SinkFilter = Callable[[Record], bool]
Redactor = Callable[[str, Any], Any]


def level_value(level: str) -> int:
    """Numeric severity for ``level``; unknown levels sort below everything."""
    return LEVEL_MAP.get(level, 0)


def _validated_level(level: str) -> int:
    """Return ``level``'s numeric value, rejecting configuration typos."""
    if not isinstance(level, str) or level.upper() not in LEVEL_MAP:
        choices = ", ".join(LEVEL_MAP)
        raise ValueError(f"Unknown log level {level!r}; expected one of: {choices}")
    return LEVEL_MAP[level.upper()]


def _positive_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer, got {value!r}")
    return value


def _nonnegative_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer, got {value!r}")
    return value


def _nonnegative_interval(name: str, value: float) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise ValueError(f"{name} must be a finite, non-negative number, got {value!r}")
    return float(value)


def _validated_overflow_policy(value: str) -> str:
    if value not in _OVERFLOW_POLICIES:
        choices = ", ".join(sorted(_OVERFLOW_POLICIES))
        raise ValueError(f"Unknown overflow_policy {value!r}; expected one of: {choices}")
    return value


def _validated_block_timeout(value: float | None) -> float | None:
    """``None`` waits as long as it takes; a number bounds each blocked push."""
    if value is None:
        return None
    return _nonnegative_interval("block_timeout", value)


def _validated_urgent_level(value: str | bool | None) -> str | None:
    """A level name, or ``None``/``False`` for "no record is urgent"."""
    if value is None or value is False:
        return None
    if isinstance(value, str) and value.upper() in LEVEL_MAP:
        return value.upper()
    choices = ", ".join(LEVEL_MAP)
    raise ValueError(
        f"urgent_level must be one of {choices}, or None/False to disable, got {value!r}"
    )


#: ``json.dumps`` builds a new ``JSONEncoder`` on every call that passes an option such
#: as ``default``: once per record for JSON, once per *field* for logfmt. One shared
#: encoder produces identical output without that. It holds configuration only, so
#: sharing it between threads is safe (the standard library does the same).
_encode_json = json.JSONEncoder(default=str).encode


def _report_internal_error(context: str) -> None:
    """Report a loglyte-internal failure to stderr without raising.

    A logging library must never take down the calling application, and must never
    let one misbehaving sink or record destroy a whole batch.
    """
    with contextlib.suppress(Exception):
        sys.stderr.write(f"--- loglyte internal error ({context}) ---\n")
        traceback.print_exc(file=sys.stderr)


def _remove_quietly(paths: Iterable[str]) -> None:
    """Delete paths, ignoring the ones that are already gone."""
    for path in paths:
        with contextlib.suppress(OSError):
            os.remove(path)


def _has_writers(path: str) -> bool:
    """Whether any writer is attached to ``path`` (holds a shared ``flock`` on it)."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except OSError:
        return False  # no flock on this filesystem: nobody can be attached
    finally:
        os.close(fd)  # also releases the probe's lock
    return False


def _write_all(stream: Any, payload: str) -> None:
    """Write a complete text payload even when a custom stream writes partially."""
    remaining = payload
    while remaining:
        written = stream.write(remaining)
        if written is None:
            return
        if not isinstance(written, int) or written <= 0:
            raise OSError("stream write made no progress")
        remaining = remaining[written:]


class BaseSink(ABC):
    """Abstract Base Class for loglyte sinks."""

    __slots__ = (
        "min_level",
        "_render_lock",
        "json_mode",
        "timestamp_mode",
        "_filters",
        "_renderer",
        "_redactor",
        "_renderer_takes_seq",
        "_sample_rate",
        "_rate_limit",
        "_rate_tokens",
        "_rate_updated_at",
    )

    def __init__(
        self,
        level: str = "INFO",
        json_mode: bool = False,
        *,
        render_mode: str | None = None,
        renderer: Renderer | None = None,
        timestamp_mode: str = "none",
        redact_fields: Iterable[str] = (),
        redactor: Redactor | None = None,
        sample: float = 1.0,
        rate_limit: float | None = None,
    ):
        self._render_lock = threading.RLock()
        self.min_level = _validated_level(level)
        if render_mode is None:
            render_mode = "json" if json_mode else "text"
        if render_mode not in {"text", "json", "logfmt"}:
            raise ValueError("render_mode must be 'text', 'json', or 'logfmt'")
        if json_mode and render_mode != "json":
            raise ValueError("json_mode=True cannot be combined with another render_mode")
        if renderer is not None and not callable(renderer):
            raise TypeError("renderer must be callable")
        if timestamp_mode not in {"none", "iso"}:
            raise ValueError("timestamp_mode must be 'none' or 'iso'")
        if redactor is not None and not callable(redactor):
            raise TypeError("redactor must be callable")
        if not isinstance(sample, (int, float)) or isinstance(sample, bool) or not 0 <= sample <= 1:
            raise ValueError(f"sample must be a number from 0 to 1, got {sample!r}")
        if rate_limit is not None and (
            not isinstance(rate_limit, (int, float))
            or isinstance(rate_limit, bool)
            or not math.isfinite(rate_limit)
            or rate_limit <= 0
        ):
            raise ValueError(f"rate_limit must be a positive finite number, got {rate_limit!r}")
        self.json_mode = render_mode == "json"
        self.timestamp_mode = timestamp_mode
        self._sample_rate = float(sample)
        self._rate_limit = float(rate_limit) if rate_limit is not None else None
        self._rate_tokens = self._rate_limit if self._rate_limit is not None else 0.0
        self._rate_updated_at = time.monotonic()
        # Built-in renderers accept the record's seq; a user-supplied renderer keeps
        # the five-argument signature it was written against.
        self._renderer_takes_seq = renderer is None
        self._renderer = renderer or (
            _render_logfmt
            if render_mode == "logfmt"
            else _render_text_iso
            if render_mode == "text" and timestamp_mode == "iso"
            else None
        )
        self._filters: list[SinkFilter] = []
        sensitive = frozenset(redact_fields)
        if redactor is not None:
            self._redactor = lambda fields: {
                key: redactor(key, value) for key, value in fields.items()
            }
        elif sensitive:
            self._redactor = lambda fields: {
                key: "***" if key in sensitive else value for key, value in fields.items()
            }
        else:
            self._redactor = None

    @abstractmethod
    def write_batch(self, items: list[Record]) -> None:
        raise NotImplementedError

    # Deliberately not abstract: an optional hook, so existing custom sinks need no change.
    def close(self) -> None:  # noqa: B027
        """Release anything held open between batches (a file handle, a socket).

        The dispatcher calls this when the sink is replaced and when it stops. The
        sink must stay usable: the next ``write_batch`` reacquires what it needs.
        """

    def close_idle(self, now: float) -> None:  # noqa: B027
        """Release idle resources when the dispatcher's periodic writer checks."""

    def _accepts(self, level: str) -> bool:
        return level_value(level) >= self.min_level

    def add_filter(self, filter_: SinkFilter) -> None:
        """Run ``filter_`` during dispatch; false results omit that record here."""
        if not callable(filter_):
            raise TypeError("filter must be callable")
        with self._render_lock:
            self._filters.append(filter_)

    def remove_filter(self, filter_: SinkFilter) -> None:
        """Remove a previously registered per-sink filter if present."""
        with self._render_lock, contextlib.suppress(ValueError):
            self._filters.remove(filter_)

    def _allows_delivery(self) -> bool:
        """Sample and rate-limit when a batch is flushed, not as each record is logged."""
        if self._sample_rate < 1 and random.random() >= self._sample_rate:
            return False
        if self._rate_limit is None:
            return True
        now = time.monotonic()
        self._rate_tokens = min(
            self._rate_limit,
            self._rate_tokens + (now - self._rate_updated_at) * self._rate_limit,
        )
        self._rate_updated_at = now
        if self._rate_tokens < 1:
            return False
        self._rate_tokens -= 1
        return True

    @staticmethod
    def _colourise(level: str, payload: str) -> str:
        colours = {
            "DEBUG": "\x1b[36m",
            "INFO": "\x1b[32m",
            "WARNING": "\x1b[33m",
            "ERROR": "\x1b[31m",
            "CRITICAL": "\x1b[1;31m",
        }
        return f"{colours.get(level, '')}{payload}\x1b[0m" if level in colours else payload

    def _render(self, items: list[Record], *, colour: bool = False) -> str:
        # A sink shared by dispatchers must serialize its token-bucket state too,
        # including on free-threaded Python. One acquisition per batch.
        with self._render_lock:
            return self._render_unlocked(items, colour=colour)

    def _render_unlocked(self, items: list[Record], *, colour: bool = False) -> str:
        """Format every accepted record in ``items`` into a single string.

        A record that fails to format is reported to stderr and skipped, so one bad
        value cannot discard the rest of the batch.
        """
        formatted = []
        render = self._renderer or self._format_item
        if not self._renderer_takes_seq:
            custom = render

            def render(ts, level, func, msg, extra, seq=None):  # type: ignore[no-redef]
                return custom(ts, level, func, msg, extra)

        # Keep the no-callback loop separate: ordinary batches avoid a filter
        # generator, field transform and tuple reconstruction on every record.
        if not self._filters and self._redactor is None:
            for item in items:
                level = item[1]
                if not self._accepts(level) or not self._allows_delivery():
                    continue
                try:
                    rendered = render(*item)
                    formatted.append(self._colourise(level, rendered) if colour else rendered)
                except Exception:
                    _report_internal_error(f"formatting {level} record from {item[2]!r}")
            return "".join(formatted)

        for item in items:
            level = item[1]
            if not self._accepts(level) or not self._allows_delivery():
                continue
            try:
                if all(filter_(item) for filter_ in self._filters):
                    extra = item[4]
                    fields = self._redactor(extra) if self._redactor is not None else extra
                    rendered = render(item[0], level, item[2], item[3], fields, *item[5:])
                    formatted.append(self._colourise(level, rendered) if colour else rendered)
            except Exception:
                _report_internal_error(f"filtering or formatting {level} record from {item[2]!r}")
        return "".join(formatted)

    def _format_item(
        self,
        ts: float,
        level: str,
        func_name: str,
        message: str,
        extra: dict[str, Any],
        seq: int | None = None,
    ) -> str:
        if self.json_mode:
            payload: dict[str, Any] = {
                "timestamp": ts,
                "level": level,
                "logger": func_name,
                "message": message,
            }
            if seq is not None:
                payload["seq"] = seq
            for key, value in extra.items():
                payload[f"extra_{key}" if key in _RESERVED_FIELDS else key] = value
            # default=str keeps a non-serializable value from destroying the batch.
            return _encode_json(payload) + "\n"

        extra_str = f" | {extra}" if extra else ""
        return f"[{level}] {func_name}: {message}{extra_str}\n"


def _render_text_iso(
    ts: float,
    level: str,
    func_name: str,
    message: str,
    extra: dict[str, Any],
    seq: int | None = None,
) -> str:
    # Text is for people; seq is left to the structured formats.
    timestamp = datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds")
    timestamp = timestamp.replace("+00:00", "Z")
    extra_str = f" | {extra}" if extra else ""
    return f"{timestamp} [{level}] {func_name}: {message}{extra_str}\n"


def _render_logfmt(
    ts: float,
    level: str,
    func_name: str,
    message: str,
    extra: dict[str, Any],
    seq: int | None = None,
) -> str:
    payload = {
        "timestamp": ts,
        "level": level,
        "logger": func_name,
        "message": message,
        **({"seq": seq} if seq is not None else {}),
        **{
            f"extra_{key}" if key in _RESERVED_FIELDS else key: value
            for key, value in extra.items()
        },
    }
    return " ".join(f"{key}={_encode_json(value)}" for key, value in payload.items()) + "\n"


class StreamSink(BaseSink):
    """Writes to a text stream.

    The stream is resolved per batch rather than captured at construction, so
    reassigning ``sys.stdout``/``sys.stderr`` (test capture, redirection, a
    supervisor rebinding them) is honoured.
    """

    __slots__ = ("_colour",)

    def __init__(self, *args: Any, color: str | bool = "auto", **kwargs: Any):
        super().__init__(*args, **kwargs)
        if color is True:
            color = "always"
        elif color is False:
            color = "never"
        if color not in {"auto", "always", "never"}:
            raise ValueError("color must be 'auto', 'always', or 'never'")
        if self.json_mode or self._renderer is _render_logfmt:
            if color == "always":
                raise ValueError("color is only available with text output")
            color = "never"
        self._colour = color

    def _stream(self) -> Any:
        raise NotImplementedError

    def write_batch(self, items: list[Record]) -> None:
        stream = self._stream()
        colour = self._colour == "always" or (
            self._colour == "auto" and bool(getattr(stream, "isatty", lambda: False)())
        )
        payload = self._render(items, colour=colour)
        if payload:
            _write_all(stream, payload)
            stream.flush()


class StdoutSink(StreamSink):
    """Writes to ``sys.stdout``."""

    __slots__ = ()

    def _stream(self) -> Any:
        return sys.stdout


class StderrSink(StreamSink):
    """Writes to ``sys.stderr``.

    Conventional for diagnostics: it keeps log output from interleaving with a
    program's actual stdout, which matters for anything piped or parsed.
    """

    __slots__ = ()

    def _stream(self) -> Any:
        return sys.stderr


def _open_for_append(path: str) -> Any:
    """Open ``path`` for appending text, letting others rename or delete it.

    The handle is kept open between batches. On POSIX that never stops another
    process from rotating the file. Windows' ``open()`` omits FILE_SHARE_DELETE, so
    while we held the file, logrotate-style tools (and other processes' rotation)
    failed with a sharing violation. On Windows the file is opened through
    CreateFileW with every share flag, restoring the 1.x behaviour, where the file
    was only open during a write.
    """
    opener = _share_delete_opener if os.name == "nt" else None
    return open(path, "a", encoding="utf-8", opener=opener)  # noqa: SIM115 - kept open


def _share_delete_opener(path: str, flags: int) -> int:  # pragma: no cover - Windows only
    """``open(opener=...)`` hook: an append-only descriptor others may rename or delete."""
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel32.CreateFileW
    create.restype = wintypes.HANDLE
    create.argtypes = (
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    )
    file_append_data, file_read_attributes, synchronize = 0x0004, 0x0080, 0x00100000
    share_all = 0x1 | 0x2 | 0x4  # FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE
    open_always, file_attribute_normal = 4, 0x80
    handle = create(
        os.fspath(path),
        file_append_data | file_read_attributes | synchronize,
        share_all,
        None,
        open_always,
        file_attribute_normal,
        None,
    )
    if handle is None or handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        # O_BINARY: Python's text layer already translates newlines; the C runtime
        # must not do it a second time.
        return msvcrt.open_osfhandle(handle, os.O_WRONLY | os.O_APPEND | os.O_BINARY)
    except BaseException:
        kernel32.CloseHandle(wintypes.HANDLE(handle))
        raise


class FileSink(BaseSink):
    """Buffered file sink with size/time-based rotation and retention cleanup.

    ``process_safe=True`` serialises complete batches and rotation through a small
    sidecar lock file. It is intended for several Python processes writing the same
    file; leave it off for the lowest-latency single-process path.
    """

    __slots__ = (
        "file_path",
        "max_bytes",
        "rotation_seconds",
        "retention_count",
        "compression",
        "process_safe",
        "_last_rotation_time",
        "_rotated_name",
        "_io_lock",
        "_handle",
        "_handle_id",
        "_handle_pid",
        "_locks_unavailable",
        "idle_timeout",
        "_last_write",
    )

    def __init__(
        self,
        file_path: str,
        level: str = "INFO",
        json_mode: bool = False,
        max_bytes: int = 10_000_000,
        rotation_seconds: int | None = None,
        retention_count: int | None = 5,
        process_safe: bool = False,
        compression: str | None = None,
        *,
        idle_timeout: float | None = None,
        render_mode: str | None = None,
        renderer: Renderer | None = None,
        timestamp_mode: str = "none",
        redact_fields: Iterable[str] = (),
        redactor: Redactor | None = None,
        sample: float = 1.0,
        rate_limit: float | None = None,
    ):
        super().__init__(
            level,
            json_mode,
            render_mode=render_mode,
            renderer=renderer,
            timestamp_mode=timestamp_mode,
            redact_fields=redact_fields,
            redactor=redactor,
            sample=sample,
            rate_limit=rate_limit,
        )
        _nonnegative_int("max_bytes", max_bytes)
        if rotation_seconds is not None:
            _nonnegative_int("rotation_seconds", rotation_seconds)
        if retention_count is not None:
            _nonnegative_int("retention_count", retention_count)
        if not isinstance(process_safe, bool):
            raise ValueError(f"process_safe must be a boolean, got {process_safe!r}")
        if compression not in {None, "gzip"}:
            raise ValueError("compression must be 'gzip' or None")
        self.file_path = file_path
        self.max_bytes = max_bytes
        self.rotation_seconds = rotation_seconds
        self.retention_count = retention_count
        self.compression = compression
        self.process_safe = process_safe
        self.idle_timeout = (
            None if idle_timeout is None else _nonnegative_interval("idle_timeout", idle_timeout)
        )
        self._last_write = time.monotonic()
        # Monotonic: rotation intervals must not be affected by NTP steps or DST.
        self._last_rotation_time = time.monotonic()
        # re.escape: a log named ``app[0].log`` is a literal name, not a character class.
        self._rotated_name = re.compile(re.escape(os.path.basename(file_path)) + _ROTATED_SUFFIX)
        # The open log file, kept between batches (see _handle_for). ``_handle_id`` is
        # the (device, inode) it was opened on, ``_handle_pid`` the process that opened it.
        self._io_lock = threading.Lock()
        self._handle: Any = None
        self._handle_id: tuple[int, int] | None = None
        self._handle_pid: int | None = None
        # Set when the filesystem refuses flock: writer tracking is then impossible,
        # so the sink falls back to compressing at rotation (the 1.x behaviour).
        self._locks_unavailable = False

        parent = os.path.dirname(os.path.abspath(file_path))
        os.makedirs(parent, exist_ok=True)

    def _stat_log(self) -> os.stat_result | None:
        """One ``stat`` per batch; it serves the rotation check and the handle check.

        One call, not exists() then getsize(): another process can rotate the file
        away between two calls, and the second one would raise.
        """
        try:
            return os.stat(self.file_path)
        except FileNotFoundError:
            return None

    def _should_rotate(self, st: os.stat_result | None) -> bool:
        elapsed = time.monotonic() - self._last_rotation_time
        time_triggered = self.rotation_seconds is not None and elapsed >= self.rotation_seconds

        if st is None:
            # Nothing to rotate, but keep the interval clock moving so an idle period
            # does not force a spurious rotation on the very next write.
            if time_triggered:
                self._last_rotation_time = time.monotonic()
            return False

        size_triggered = self.max_bytes > 0 and st.st_size >= self.max_bytes
        return size_triggered or time_triggered

    def _claim_rotated_path(self) -> str:
        """Reserve an unused rotation target and return it.

        ``strftime`` has one-second resolution, so the timestamp alone does not
        identify a file: two rotations in the same second would land on the same name.
        A random token makes the name unique without keeping any state, and each name
        is *claimed* by creating it exclusively (``O_EXCL``) rather than merely observed
        to be free, so a concurrent rotation -- in this process or another one -- cannot
        take the same name between the check and the rename. Under gzip the compressed
        name is claimed too: it is the file that survives the rotation, so leaving it
        unclaimed is what let a second rotation overwrite the first one's archive.
        """
        stamp = time.strftime(_ROTATION_STAMP)
        suffixes = ("", ".gz") if self.compression == "gzip" else ("",)
        for _ in range(_ROTATION_CLAIM_ATTEMPTS):
            candidate = f"{self.file_path}.{stamp}.{os.urandom(_ROTATION_TOKEN_BYTES).hex()}"
            claimed: list[str] = []
            try:
                for suffix in suffixes:
                    # O_EXCL fails if the name exists, so the winner is decided by the
                    # filesystem rather than by a check we race against.
                    descriptor = os.open(
                        candidate + suffix, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666
                    )
                    os.close(descriptor)
                    claimed.append(candidate + suffix)
            except FileExistsError:
                _remove_quietly(claimed)  # release the half-claimed name, then retry
                continue
            return candidate
        raise OSError(f"could not claim a rotation target for {self.file_path!r}")

    def _rotate_and_cleanup(self) -> None:
        # Let go of the file before moving it: Windows refuses to rename an open file,
        # and everywhere else the handle would keep appending to the archive.
        self._close_handle()
        rotated_path = self._claim_rotated_path()
        try:
            # os.replace, not os.rename: the claimed placeholder is in the way, and
            # Windows' rename refuses an existing target.
            os.replace(self.file_path, rotated_path)
        except FileNotFoundError:
            # Another process rotated this file first. Its records are safe in its own
            # archive; leave the placeholders behind and let the next write start fresh.
            _remove_quietly(f"{rotated_path}{suffix}" for suffix in ("", ".gz"))
            return
        if self.compression == "gzip" and self._tracks_writers():
            # Other writers may still point at the file just renamed: compress only
            # what nobody is attached to. Alone, that includes this archive, now.
            self._sweep(own=os.path.basename(rotated_path))
        elif self.compression == "gzip":
            # process_safe (every writer is excluded by the lock) or no POSIX locks.
            compressed_path = f"{rotated_path}.gz"
            with open(rotated_path, "rb") as source, gzip.open(compressed_path, "wb") as target:
                shutil.copyfileobj(source, target)
            os.remove(rotated_path)
        self._last_rotation_time = time.monotonic()

        if self.retention_count is None:
            return

        # Only files this sink could have written are retention candidates. A plain
        # ``app.log.*`` match also covers an operator's ``app.log.backup``, another
        # sink's ``app.log.audit``, and the process-safe ``app.log.lock`` sidecar.
        directory = os.path.dirname(self.file_path) or os.curdir
        archives: dict[str, list[tuple[float, str]]] = {}
        with contextlib.suppress(OSError):  # directory replaced underneath us
            for entry in os.scandir(directory):
                if not self._rotated_name.fullmatch(entry.name):
                    continue
                with contextlib.suppress(OSError):  # concurrently removed
                    if entry.is_file():
                        # An archive and its .gz (a pending compression, or the name
                        # reserved for it) are one archive, not two.
                        stem = entry.name.removesuffix(".gz")
                        archives.setdefault(stem, []).append((entry.stat().st_mtime, entry.path))
        oldest_first = sorted(archives.values(), key=lambda files: max(files)[0])

        tracked = self._tracks_writers()
        while len(oldest_first) > self.retention_count:
            files = oldest_first.pop(0)
            # Never delete a file a writer is still attached to: its next records
            # would go to a file nobody can reach, which is the loss B6 was about.
            if tracked and any(_has_writers(path) for _, path in files):
                continue
            for _, path in files:
                with contextlib.suppress(OSError):
                    os.remove(path)

    @staticmethod
    def _thread_lock(path: str) -> threading.Lock:
        """Coordinate separate FileSink instances in this process as well."""
        with _FILE_LOCKS_LOCK:
            return _FILE_LOCKS.setdefault(path, threading.Lock())

    @contextlib.contextmanager
    def _process_lock(self) -> Iterable[None]:
        """Lock the sidecar file across processes for one write/rotation operation."""
        lock_path = f"{self.file_path}.lock"
        with open(lock_path, "a+", encoding="utf-8") as lock_file:
            if fcntl is not None:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            elif msvcrt is not None:  # pragma: no cover - Windows-only branch
                # No placeholder byte: LockFile may lock past end-of-file. Writing
                # one raced -- a second process could try to write it while the
                # first already held the lock, and fail with PermissionError.
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                if fcntl is not None:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                elif msvcrt is not None:  # pragma: no cover - Windows-only branch
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)

    def _handle_for(self, st: os.stat_result | None) -> Any:
        """The open log file, reopened only when it no longer is ``file_path``.

        Keeping the file open saves an open, a close and the checks ``open()`` makes
        on every batch. The ``stat`` already taken for rotation shows whether the
        path still names the file we hold: if it was renamed (logrotate, another
        process's rotation) or deleted, the inode differs or is gone, and we reopen.
        A forked child reopens too, rather than sharing its parent's stream object.
        """
        handle = self._handle
        if (
            handle is not None
            and st is not None
            and (st.st_dev, st.st_ino) == self._handle_id
            and self._handle_pid == os.getpid()
        ):
            return handle
        self._close_handle()
        if handle is not None and self._tracks_writers():
            # We just let go of a file that is no longer the log: if we were the last
            # writer on it, it is ours to compress.
            self._sweep()

        tracked = self._tracks_writers()
        for _ in range(_OPEN_ATTEMPTS):
            handle = _open_for_append(self.file_path)
            try:
                info = os.fstat(handle.fileno())
                registered = not tracked or self._register(handle, info)
            except BaseException:
                # Close it here and now, not whenever the garbage collector gets to it.
                handle.close()
                raise
            if registered:
                break
            handle.close()  # rotated away before we registered: open the new log
            # That file was the log when we opened it, so it is an archive now (not
            # a reserved name), and our brief registration may have stopped its
            # rotating writer from compressing or clearing it. Finish that job.
            self._sweep(own_ids=frozenset({(info.st_dev, info.st_ino)}))
        else:
            raise OSError(
                f"could not register a writer for {self.file_path!r} after {_OPEN_ATTEMPTS} attempts"
            )
        self._handle = handle
        self._handle_id = (info.st_dev, info.st_ino)
        self._handle_pid = os.getpid()
        return handle

    def _tracks_writers(self) -> bool:
        """Whether this sink takes part in tracking who is attached to a log file.

        Needed only where a rotated file is deleted (gzip) and writers are not
        already excluded by ``process_safe``; needs POSIX ``flock``.
        """
        return (
            self.compression == "gzip"
            and not self.process_safe
            and fcntl is not None
            and not self._locks_unavailable
        )

    def _register(self, handle: Any, info: os.stat_result) -> bool:
        """Mark this writer as attached to the file it just opened.

        A shared ``flock`` on the log itself, held until the handle closes: the
        kernel's record, visible to every process and dropped when a process dies,
        of who is still pointed at the file. Then check the file is still the log;
        a rotation may have renamed it between ``open()`` and here.
        """
        try:
            # Non-blocking: an exclusive holder is compressing this file, so it is no
            # longer the log. Move on rather than wait for the compression.
            fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        except OSError:
            # This filesystem has no flock (some FUSE and network mounts): nobody can
            # be tracked here, so stop trying and keep writing.
            self._locks_unavailable = True
            return True
        try:
            live = os.stat(self.file_path)
        except FileNotFoundError:
            return False
        return (live.st_dev, live.st_ino) == (info.st_dev, info.st_ino)

    def _sweep(
        self, own: str | None = None, own_ids: frozenset[tuple[int, int]] = frozenset()
    ) -> None:
        """Compress every rotated, uncompressed archive that no writer is attached to.

        Uncompressed archives are the queue: the writer that rotated a file, the last
        writer to leave it, and any later rotation all try, and the exclusive lock
        decides who does it. ``own`` (a name) and ``own_ids`` (device and inode) are
        files this sink knows to be real archives even when empty: one it has just
        rotated, or one that was the log when it opened it.
        """
        directory = os.path.dirname(self.file_path) or os.curdir
        try:
            names = [
                entry.name
                for entry in os.scandir(directory)
                if self._rotated_name.fullmatch(entry.name) and not entry.name.endswith(".gz")
            ]
        except OSError:
            return
        for name in names:
            try:
                self._compress_if_unattached(
                    os.path.join(directory, name), own=name == own, own_ids=own_ids
                )
            except Exception:
                # One archive that cannot be compressed must not stop the batch.
                _report_internal_error(f"compressing {name!r}")

    def _compress_if_unattached(
        self, path: str, *, own: bool, own_ids: frozenset[tuple[int, int]]
    ) -> None:
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return  # compressed and removed by someone else meanwhile
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return  # a writer is still attached (it compresses when it leaves)
            except OSError:
                self._locks_unavailable = True  # no flock here; see _register
                return
            # Holding the exclusive lock, nobody can attach any more: writers only
            # register on the live log, and this file is not it.
            info = os.fstat(fd)
            if info.st_nlink == 0:
                return  # another sweep compressed and removed it before we locked
            own = own or (info.st_dev, info.st_ino) in own_ids
            compressed = f"{path}.gz"
            if info.st_size == 0:
                # Holds no records: a stale rotation of a file another writer had only
                # just created. Ours is certainly an archive; someone else's only once
                # it is old, since a fresh one may be a name reserved for a rename.
                if own or time.time() - info.st_mtime > _EMPTY_ARCHIVE_GRACE:
                    _remove_quietly([path])
                    with contextlib.suppress(OSError):
                        if os.path.getsize(compressed) == 0:
                            os.remove(compressed)  # its reserved, never-written .gz
                return
            # Overwrites the reserved name, or a partial .gz from an interrupted
            # compression: while we hold the lock nobody else is compressing this.
            with os.fdopen(os.dup(fd), "rb") as source, gzip.open(compressed, "wb") as target:
                shutil.copyfileobj(source, target)
            os.remove(path)
        finally:
            os.close(fd)

    def _close_handle(self) -> None:
        handle, self._handle = self._handle, None
        self._handle_id = None
        if handle is not None:
            with contextlib.suppress(OSError, ValueError):
                handle.close()

    def close(self) -> None:
        """Close the log file if it is open. The next batch reopens it.

        With gzip, closing also lets go of the file, so a rotated file this writer
        was the last one attached to is compressed now.
        """
        with self._io_lock:
            self._close_handle()
            if self._tracks_writers():
                self._sweep()

    def close_idle(self, now: float) -> None:
        if self.idle_timeout is None:
            return
        with self._io_lock:
            if self._handle is not None and now - self._last_write >= self.idle_timeout:
                self._close_handle()
                if self._tracks_writers():
                    self._sweep()

    def __del__(self) -> None:
        # Close explicitly so a discarded sink does not leave an unclosed file (and a
        # ResourceWarning) for the garbage collector. Partly built or torn-down
        # objects may lack the slot; nothing to do then.
        with contextlib.suppress(Exception):
            self._close_handle()

    def _write_payload(self, payload: str) -> None:
        st = self._stat_log()
        if self._should_rotate(st):
            self._rotate_and_cleanup()
            st = None  # the path was moved, here or by another process: reopen
        handle = self._handle_for(st)
        try:
            _write_all(handle, payload)
            handle.flush()
            self._last_write = time.monotonic()
        except BaseException:
            # A failed write leaves the stream in an unknown state; start afresh.
            self._close_handle()
            raise
        if self.process_safe:
            # Do not hold the file between batches when several processes share it:
            # Windows cannot rotate a file that another process holds open.
            self._close_handle()

    def write_batch(self, items: list[Record]) -> None:
        payload = self._render(items)
        if not payload:
            return
        if not self.process_safe:
            with self._io_lock:
                self._write_payload(payload)
            return
        # flock is process-wide on some systems, so use an ordinary mutex too:
        # two FileSink objects in this process must not rotate around each other.
        with self._io_lock, self._thread_lock(self.file_path), self._process_lock():
            self._write_payload(payload)


class DispatcherSink:
    """Thread-safe buffer that batches records and hands them to one writer thread.

    Producers -- every logging call -- only append to the buffer. Exactly one thread
    at a time *writes*: it drains the buffer and calls the sinks. With a background
    worker (``flush_interval > 0``) that thread is always the worker, so a logging
    call never renders, writes, rotates, compresses or sleeps through a retry
    backoff. A batch is written when any of the following happens:

    * the buffer reaches ``flush_threshold`` records (the worker is woken),
    * a record at or above ``urgent_level`` arrives (the worker is woken),
    * ``flush_interval`` seconds elapse,
    * :meth:`flush` is called (the caller waits for the worker to write),
    * the interpreter exits (via ``atexit``).

    With ``flush_interval = 0`` there is no worker, and the logging call that
    triggers a flush writes the batch itself.

    **Order.** Every record is given a sequence number (``seq``) as it is accepted,
    under the same lock that appends it, and records are written in that order.
    Because only one thread writes, and a record logged from *inside* a sink is
    only ever appended (never written in a nested flush), no record can overtake
    one accepted before it. Timestamps are reported as measured and never
    adjusted; sort by ``seq``, not by time, to recover the exact order.

    **Back-pressure.** When the buffer is full, ``overflow_policy`` decides:

    * ``block`` (default): the producer waits until the writer makes room, so
      nothing is lost. ``block_timeout`` bounds the wait; a record that times out
      is dropped and reported.
    * ``drop_newest``: the incoming record is dropped; what was logged first
      survives.
    * ``drop_oldest``: the oldest buffered record is evicted. This keeps recent
      records, but can keep an effect whose cause was dropped.

    Drops are announced in-band with a ``WARNING`` placed where the gap is, and
    the dropped records' sequence numbers are missing from the stream.

    Records below the minimum level of every configured sink are discarded in
    :meth:`push`, so output nobody would ever emit cannot evict records that matter.

    ``min_level`` is that minimum as a number (above ``CRITICAL`` when there are no
    sinks). Treat it as read-only: it is recomputed whenever ``sinks`` is set. Loggers
    compare against it before doing any per-record work.
    """

    __slots__ = (
        "_buffer",
        "_lock",
        "_space",
        "_progress",
        "_wake",
        "_flush_lock",
        "_writer_ident",
        "_capacity",
        "_sinks",
        "min_level",
        "_seq",
        "_written_seq",
        "_peak_buffered",
        "_blocked_pushes",
        "_blocked_seconds",
        "_dropped",
        "_total_dropped",
        "_drop_first_seq",
        "_drop_last_seq",
        "_drop_at_head",
        "overflow_policy",
        "block_timeout",
        "_urgent_level",
        "_urgent_value",
        "_sink_failures",
        "_last_flush_time",
        "_last_error_time",
        "_last_error",
        "failure_policy",
        "retry_attempts",
        "retry_backoff",
        "_disabled_sink_ids",
        "_last_shutdown_timed_out",
        "flush_threshold",
        "flush_interval",
        "_worker",
        "_stop",
        "_drain_on_stop",
        "_flush_requested",
        "_space_waiters",
        "_progress_waiters",
    )

    def __init__(
        self,
        capacity: int = 100_000,
        flush_threshold: int = 1_000,
        flush_interval: float = 0.5,
        overflow_policy: str = "block",
        failure_policy: str = "continue",
        retry_attempts: int = 0,
        retry_backoff: float = 0.05,
        block_timeout: float | None = None,
        urgent_level: str | None = "ERROR",
    ):
        self._capacity = _positive_int("capacity", capacity)
        flush_threshold = _positive_int("flush_threshold", flush_threshold)
        self.flush_interval = _nonnegative_interval("flush_interval", flush_interval)
        self.overflow_policy = _validated_overflow_policy(overflow_policy)
        self.block_timeout = _validated_block_timeout(block_timeout)
        self.urgent_level = urgent_level
        if failure_policy not in {"continue", "disable", "retry"}:
            raise ValueError("failure_policy must be 'continue', 'disable', or 'retry'")
        self.failure_policy = failure_policy
        self.retry_attempts = _nonnegative_int("retry_attempts", retry_attempts)
        self.retry_backoff = _nonnegative_interval("retry_backoff", retry_backoff)
        self._buffer: deque[Record] = deque(maxlen=capacity)
        self._init_locks()
        self._seq = 0
        self._written_seq = 0
        self._peak_buffered = 0
        self._blocked_pushes = 0
        self._blocked_seconds = 0.0
        self._dropped = 0
        self._total_dropped = 0
        self._reset_drop_span()
        self._sink_failures = 0
        self._last_flush_time: float | None = None
        self._last_error_time: float | None = None
        self._last_error: str | None = None
        self._disabled_sink_ids: set[int] = set()
        self._last_shutdown_timed_out = False
        self.flush_threshold = max(1, min(flush_threshold, capacity))
        self._worker: threading.Thread | None = None
        self._stop = threading.Event()
        self._drain_on_stop = True
        # True from the moment a producer wakes the worker until the worker starts
        # the drain that will cover it. While set, further producers skip the wake
        # path entirely, so crossing the threshold costs one wake per batch rather
        # than one per push for as long as the worker waits to be scheduled.
        self._flush_requested = False
        self._sinks: list[BaseSink] = [StdoutSink(level="INFO")]
        self.min_level = self._compute_min_level(self._sinks)

    def _init_locks(self) -> None:
        # ``_lock`` guards the buffer and every counter; it is held only for
        # appends, drains and bookkeeping, never while a sink runs.
        self._lock = threading.Lock()
        # Producers parked on a full buffer wait for a drain.
        self._space = threading.Condition(self._lock)
        # flush() callers wait for the writer to get past their records.
        self._progress = threading.Condition(self._lock)
        # Wakes the worker early: threshold reached, urgent record, full buffer,
        # explicit flush, or stop.
        self._wake = threading.Event()
        # Held by whichever thread is writing. Re-entrant only so that a sink may
        # call health() or swap sinks; a *nested write* is refused explicitly via
        # ``_writer_ident``, because that is what reorders records.
        self._flush_lock = threading.RLock()
        self._writer_ident: int | None = None
        # How many threads wait on each condition, so the writer only pays for
        # notify_all() -- Python code, run under ``_lock`` -- when someone waits.
        self._space_waiters = 0
        self._progress_waiters = 0

    def _reset_drop_span(self) -> None:
        self._drop_first_seq: int | None = None
        self._drop_last_seq: int | None = None
        self._drop_at_head = False

    # -- settings -----------------------------------------------------------

    @property
    def urgent_level(self) -> str | None:
        """Records at or above this level wake the writer at once; None disables."""
        return self._urgent_level

    @urgent_level.setter
    def urgent_level(self, value: str | None) -> None:
        level = _validated_urgent_level(value)
        self._urgent_level = level
        self._urgent_value = LEVEL_MAP[level] if level is not None else _LEVEL_NEVER

    # -- sink configuration -------------------------------------------------

    @staticmethod
    def _compute_min_level(sinks: list[BaseSink]) -> int:
        return min((s.min_level for s in sinks), default=_LEVEL_NEVER)

    @property
    def sinks(self) -> list[BaseSink]:
        return self._sinks

    @sinks.setter
    def sinks(self, sinks: list[BaseSink]) -> None:
        sinks = list(sinks)
        if not all(isinstance(sink, BaseSink) for sink in sinks):
            raise TypeError("sinks must contain BaseSink instances")
        min_level = self._compute_min_level(sinks)
        # Swap between batches, never during one, so every batch goes to one
        # consistent set of sinks and the stream is cut at a single point.
        with self._flush_lock:
            kept = {id(sink) for sink in sinks}
            removed = [sink for sink in self._sinks if id(sink) not in kept]
            self._sinks = sinks
            self.min_level = min_level
            with self._lock:
                self._disabled_sink_ids.intersection_update(kept)
            self._close_sinks(removed)

    def reconfigure(
        self,
        sinks: list[BaseSink],
        *,
        flush_threshold: int | None = None,
        flush_interval: float | None = None,
        overflow_policy: str | None = None,
        failure_policy: str | None = None,
        retry_attempts: int | None = None,
        retry_backoff: float | None = None,
        block_timeout: float | bool | None = None,
        urgent_level: str | bool | None = None,
    ) -> None:
        """Configure the global sinks for loglyte.

        Buffered records are drained to the *existing* sinks before the swap, so nothing
        already logged is lost or misrouted. ``None`` leaves a setting unchanged; pass
        ``urgent_level=False`` to turn early flushing of urgent records off.
        """
        # Validate everything before pausing a running worker, so a configuration
        # error cannot change delivery behaviour.
        sinks = list(sinks)
        if not all(isinstance(sink, BaseSink) for sink in sinks):
            raise TypeError("sinks must contain BaseSink instances")
        if flush_threshold is not None:
            flush_threshold = _positive_int("flush_threshold", flush_threshold)
        if flush_interval is not None:
            flush_interval = _nonnegative_interval("flush_interval", flush_interval)
        if overflow_policy is not None:
            overflow_policy = _validated_overflow_policy(overflow_policy)
        if failure_policy is not None and failure_policy not in {"continue", "disable", "retry"}:
            raise ValueError("failure_policy must be 'continue', 'disable', or 'retry'")
        if retry_attempts is not None:
            retry_attempts = _nonnegative_int("retry_attempts", retry_attempts)
        if retry_backoff is not None:
            retry_backoff = _nonnegative_interval("retry_backoff", retry_backoff)
        change_block = block_timeout is not None
        if change_block:
            block_timeout = (
                None if block_timeout is False else _validated_block_timeout(block_timeout)
            )
        change_urgent = urgent_level is not None
        if change_urgent:
            urgent_level = _validated_urgent_level(urgent_level)

        # A worker may currently be writing. Stop and join it before taking the
        # flush lock, otherwise reconfiguration can wait on its own lock.
        restart_worker = flush_interval is not None and self._worker is not None
        if restart_worker and not self.stop():
            raise TimeoutError("cannot reconfigure while the writer is stalled")

        with self._flush_lock:
            # Holding the writer lock, drain to the old sinks on this thread: asking the
            # worker to do it would wait on the lock this thread holds.
            self._write_pending()
            if flush_threshold is not None:
                self.flush_threshold = min(flush_threshold, self._capacity)
            if flush_interval is not None:
                self.flush_interval = flush_interval
            if overflow_policy is not None:
                self.overflow_policy = overflow_policy
            if failure_policy is not None:
                self.failure_policy = failure_policy
            if retry_attempts is not None:
                self.retry_attempts = retry_attempts
            if retry_backoff is not None:
                self.retry_backoff = retry_backoff
            if change_block:
                self.block_timeout = block_timeout
            if change_urgent:
                self.urgent_level = urgent_level
            self.sinks = sinks

        if restart_worker and self.flush_interval > 0:
            self._ensure_worker()

    def _close_sinks(self, sinks: list[BaseSink]) -> None:
        """Let sinks release open files. Caller holds ``_flush_lock``.

        Skipped on the writer thread: a sink that reconfigures logging from inside
        its own write must not be closed underneath itself.
        """
        if self._on_writer_thread():
            return
        for sink in sinks:
            try:
                sink.close()
            except Exception:
                _report_internal_error(f"{type(sink).__name__}.close")

    def health(self) -> dict[str, Any]:
        """Return an inexpensive snapshot of dispatcher delivery health.

        This is intentionally pull-based: normal logging calls do not pay for
        metrics collection unless an overflow or sink failure already occurred.
        It never waits for the writer, so a stalled sink cannot stall a health check.
        """
        with self._lock:
            buffered = len(self._buffer)
            dropped_pending = self._dropped
            total_dropped = self._total_dropped
            peak = self._peak_buffered
            blocked_pushes = self._blocked_pushes
            blocked_seconds = self._blocked_seconds
            last_seq = self._seq
            written_seq = self._written_seq
            disabled = set(self._disabled_sink_ids)
        worker = self._worker
        sinks = self._sinks
        return {
            "buffered_records": buffered,
            "capacity": self._capacity,
            "peak_buffered_records": peak,
            "dropped_records_pending": dropped_pending,
            "dropped_records_total": total_dropped,
            "blocked_pushes_total": blocked_pushes,
            "blocked_seconds_total": blocked_seconds,
            "last_seq": last_seq,
            "written_seq": written_seq,
            "sink_failures": self._sink_failures,
            "last_flush_time": self._last_flush_time,
            "last_error_time": self._last_error_time,
            "last_error": self._last_error,
            "disabled_sinks": [type(sink).__name__ for sink in sinks if id(sink) in disabled],
            "last_shutdown_timed_out": self._last_shutdown_timed_out,
            "failure_policy": self.failure_policy,
            "worker_running": worker is not None and worker.is_alive(),
            "overflow_policy": self.overflow_policy,
            "block_timeout": self.block_timeout,
            "urgent_level": self._urgent_level,
        }

    # -- ingest -------------------------------------------------------------

    def is_enabled(self, level: str) -> bool:
        """Whether any configured sink would accept a record at ``level``.

        Lets callers skip building a record -- reading bound context, formatting
        arguments -- that nothing would emit.
        """
        return level_value(level) >= self.min_level

    def push(
        self,
        level: str,
        message: str,
        func_name: str,
        extra: dict[str, Any] | None = None,
    ) -> None:
        levelno = LEVEL_MAP.get(level, 0)
        if levelno < self.min_level:
            return
        if (self._worker is None or self._stop.is_set()) and self.flush_interval > 0:
            self._ensure_worker()
        if extra is None:
            extra = {}

        with self._lock:
            # Timestamp and sequence number are taken together, under the lock
            # that orders the buffer. seq is the order; the timestamp is reported
            # exactly as measured, even when the wall clock steps backwards.
            ts = time.time()
            buffer = self._buffer
            if len(buffer) < self._capacity:
                self._seq += 1
                buffer.append((ts, level, func_name, message, extra, self._seq))
                pending = len(buffer)
                if pending > self._peak_buffered:
                    self._peak_buffered = pending
                full = False
            else:
                full = True

        if full:
            accepted = self._push_when_full((ts, level, func_name, message, extra))
            if accepted is None:
                return
            pending = accepted
        if not self._flush_requested and (
            pending >= self.flush_threshold
            # Urgency only wakes a background writer. With flush_interval = 0 there
            # is none, and writing a batch inline for every ERROR made an ERROR-heavy
            # producer about 65% slower; those records wait for the threshold,
            # flush() or exit, as in 1.x.
            or (levelno >= self._urgent_value and self.flush_interval > 0)
        ):
            # A drain already requested covers this record too: it was appended
            # before the worker clears the flag, and the worker drains after that.
            self._request_flush()

    def _push_when_full(self, fields: tuple[Any, ...]) -> int | None:
        """The slow path: apply ``overflow_policy``. Returns the buffered count, or
        None when the record was dropped."""
        writer = self._on_writer_thread()
        if self.overflow_policy == "block" and not writer:
            return self._append_when_space(fields)

        with self._lock:
            buffer = self._buffer
            if len(buffer) < self._capacity:  # a drain made room meanwhile
                return self._append_locked(fields)
            if self.overflow_policy == "drop_oldest":
                # deque(maxlen=...) evicts silently; make loss visible instead.
                self._note_drop(buffer[0][5], at_head=True)
                return self._append_locked(fields)
            # drop_newest -- and "block" on the writer thread, which must not wait
            # for itself: a sink that logs into a full buffer loses that record.
            self._seq += 1
            self._note_drop(self._seq, at_head=False)
        if not writer:
            self._wake_worker()
        return None

    def _append_when_space(self, fields: tuple[Any, ...]) -> int | None:
        """``block``: wait until the writer makes room. None means it timed out."""
        timeout = self.block_timeout
        # perf_counter, not monotonic: on Windows monotonic ticks every ~15.6 ms, so
        # short waits measured as zero and blocked_seconds_total hid real back-pressure.
        deadline = None if timeout is None else time.perf_counter() + timeout
        blocked_at: float | None = None
        while True:
            with self._lock:
                if len(self._buffer) < self._capacity:
                    if blocked_at is not None:
                        self._blocked_seconds += time.perf_counter() - blocked_at
                    return self._append_locked(fields)
                worker = self._worker
                if worker is not None and worker.is_alive():
                    now = time.perf_counter()
                    if blocked_at is None:
                        blocked_at = now
                        self._blocked_pushes += 1
                    if deadline is not None and now >= deadline:
                        self._blocked_seconds += now - blocked_at
                        self._seq += 1
                        self._note_drop(self._seq, at_head=False)
                        return None
                    self._wake.set()
                    # Bounded waits: if the worker dies or is stopped, re-evaluate.
                    wait = _WAIT_SLICE if deadline is None else min(_WAIT_SLICE, deadline - now)
                    self._space_waiters += 1
                    try:
                        self._space.wait(timeout=wait)
                    finally:
                        self._space_waiters -= 1
                    continue
            # Nobody else will make room (flush_interval = 0, or the worker was
            # stopped): write the backlog on this thread, then try again.
            self._write_pending()

    def _append_locked(self, fields: tuple[Any, ...]) -> int:
        """Append with the next sequence number. Caller holds ``_lock``."""
        self._seq += 1
        self._buffer.append((*fields, self._seq))
        pending = len(self._buffer)
        if pending > self._peak_buffered:
            self._peak_buffered = pending
        return pending

    def _note_drop(self, seq: int, *, at_head: bool) -> None:
        """Count one lost record. Caller holds ``_lock``."""
        self._dropped += 1
        self._total_dropped += 1
        if self._drop_first_seq is None:
            self._drop_first_seq = seq
        self._drop_last_seq = seq
        self._drop_at_head = self._drop_at_head or at_head

    def _on_writer_thread(self) -> bool:
        """Whether the calling thread is inside a flush (i.e. a sink is logging)."""
        return self._writer_ident == threading.get_ident()

    def _wake_worker(self) -> None:
        if not self._wake.is_set():
            self._wake.set()

    def _request_flush(self) -> None:
        """Threshold reached or urgent record: get the buffer written, soon."""
        if self._on_writer_thread():
            # A sink is logging. Its record goes out with a later batch; writing it
            # now would put it -- and anything queued behind it -- ahead of the
            # batch in flight. Not waking the worker also stops a sink that logs on
            # every write from spinning the worker.
            return
        worker = self._worker
        if worker is not None and worker.is_alive():
            with self._lock:
                self._flush_requested = True
                self._wake.set()
        else:
            self._write_pending()

    # -- background flushing ------------------------------------------------

    def _ensure_worker(self, *, force: bool = False) -> None:
        """Start the background writer on first use.

        Started lazily rather than at import so that merely importing loglyte does
        not spawn a thread in processes that never log.
        """
        if self.flush_interval <= 0 and not force:
            return
        with self._lock:
            if self._worker is not None and self._worker.is_alive():
                return
            # A timed-out stop may have left a reference to a worker that has since
            # exited. Its pending wake flag must not suppress the new worker's wakes.
            self._flush_requested = False
            self._stop.clear()
            worker = threading.Thread(target=self._run, name="loglyte-flusher", daemon=True)
            # Publish only once started. A producer that saw an assigned but
            # not-yet-alive worker would conclude there is none and write the batch
            # itself. Starting under the lock is safe: the worker takes ``_lock``
            # only after it has been woken.
            worker.start()
            self._worker = worker

    def _run(self) -> None:
        wake, stop = self._wake, self._stop
        while True:
            wake.wait(self.flush_interval if self.flush_interval > 0 else None)
            if stop.is_set():
                if self._drain_on_stop:
                    # The last batch is written by the same single writer as every
                    # other one, and ``stop``'s timeout bounds it.
                    try:
                        self._write_pending()
                    except Exception:
                        _report_internal_error("final background flush")
                return
            # Clear before draining: a wake-up that lands after this point is for
            # records this drain may miss, so it must survive to the next loop.
            # Event first, then flag. In the other order a producer could set both
            # in between, the event would be cleared under a flag still set, and
            # every later producer would skip waking the worker until the timer.
            # In this order "flag set" always means "event set, or a drain is about
            # to start after the producer's append".
            with self._lock:
                wake.clear()
                self._flush_requested = False
            try:
                self._write_pending()
                with self._flush_lock:
                    for sink in self._sinks:
                        sink.close_idle(time.monotonic())
            except Exception:
                _report_internal_error("background flush")

    def stop(self, flush: bool = True, timeout: float | None = 5.0) -> bool:
        """Stop the background writer and (by default) drain what is buffered.

        The worker writes the final batch itself, so ``timeout`` bounds the whole
        shutdown, including that write. If it expires, nothing further is written on
        this thread (that would race the stuck worker) and False is returned.

        Registered with ``atexit`` so the daemon thread is joined *before* the
        interpreter tears down, rather than being killed part-way through a write.
        A later :meth:`push` restarts the writer.
        """
        return self._halt(flush=flush, timeout=timeout, close_sinks=True)

    def _halt(self, *, flush: bool, timeout: float | None, close_sinks: bool) -> bool:
        if timeout is not None:
            timeout = _nonnegative_interval("timeout", timeout)
        self._drain_on_stop = flush
        self._stop.set()
        self._wake.set()
        worker = self._worker
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout=timeout)
            if worker.is_alive():
                self._last_shutdown_timed_out = True
                return False
        self._worker = None
        self._flush_requested = False  # no worker left to honour it
        self._last_shutdown_timed_out = False
        with self._lock:
            # Blocked producers and flush() callers were waiting on the worker;
            # with no worker left they must make progress themselves.
            self._space.notify_all()
            self._progress.notify_all()
        if flush:
            # Normally a no-op: the worker wrote the backlog before exiting. This
            # covers having no worker, and records accepted after its final drain.
            self._write_pending()
        if close_sinks:
            with self._flush_lock:
                # Release open files; a later push restarts the writer and they reopen.
                self._close_sinks(self._sinks)
        return True

    shutdown = stop

    def __enter__(self) -> DispatcherSink:
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.stop()

    # -- drain and write ----------------------------------------------------

    def _drain(self) -> tuple[list[Record], int]:
        """Take everything buffered. Returns the records and the last seq they cover.

        The buffer is swapped for an empty one rather than copied, so the lock is
        held for a constant, tiny amount of work. That matters under the GIL: a
        writer interrupted while holding the lock makes every producer queue behind
        it, and then behind the writer's whole render.
        """
        with self._lock:
            buffer = self._buffer
            upto = self._seq
            if not buffer and not self._dropped:
                return [], upto
            self._buffer = deque(maxlen=self._capacity)
            dropped, self._dropped = self._dropped, 0
            first, last, at_head = self._drop_first_seq, self._drop_last_seq, self._drop_at_head
            self._reset_drop_span()
            if self._space_waiters:
                self._space.notify_all()

        items: list[Record] = list(buffer)
        if dropped:
            # Surface the loss in-band, at the gap: drop_oldest loses the start of
            # the backlog, drop_newest and a timed-out block lose its end. Every
            # record in this snapshot was accepted before the drops were noted,
            # because space only ever appears through a drain.
            notice = (
                time.time(),
                "WARNING",
                "loglyte",
                f"Log buffer overflow: {dropped} record(s) dropped "
                f"(capacity={self._capacity}, policy={self.overflow_policy}). "
                "Sinks cannot keep up.",
                {
                    "dropped_records": dropped,
                    "capacity": self._capacity,
                    "overflow_policy": self.overflow_policy,
                    "dropped_seq_first": first,
                    "dropped_seq_last": last,
                },
            )
            if at_head:
                items.insert(0, notice)
            else:
                items.append(notice)
        return items, upto

    def _write_pending(self) -> None:
        """Drain the buffer and write it to every sink, as the single writer."""
        if self._on_writer_thread():
            return  # never nest a write inside a write: that reorders records
        with self._flush_lock:
            self._writer_ident = threading.get_ident()
            try:
                # One pass writes one snapshot of the buffer, so it always ends:
                # records accepted meanwhile -- including any a sink logs -- wait
                # for the next pass. A backlog is handed to the sinks in slices of
                # bounded size, oldest first, so no single sink call, and no single
                # GIL-holding render or encode, grows with the backlog.
                items, upto = self._drain()
                limit = max(self.flush_threshold, _MIN_BATCH)
                for start in range(0, len(items), limit):
                    batch = items if len(items) <= limit else items[start : start + limit]
                    for sink in self._sinks:
                        if id(sink) not in self._disabled_sink_ids:
                            self._write_to_sink(sink, batch)
                    self._last_flush_time = time.time()
                    if start + limit < len(items):
                        self._mark_written(batch[-1][5])
                self._mark_written(upto)
            finally:
                self._writer_ident = None

    def _mark_written(self, seq: int) -> None:
        """Record that everything up to ``seq`` has been written; wake flush()."""
        with self._lock:
            if seq > self._written_seq:
                self._written_seq = seq
            if self._progress_waiters:
                self._progress.notify_all()

    def flush(self, timeout: float | None = None) -> bool:
        """Write every record logged before this call, and return once it is written.

        With a background worker running, the worker does the writing and this call
        waits for it, so there is only ever one writer. Without one, the batch is
        written on the calling thread. Called from inside a sink, this returns at
        once: the batch in flight is already being written.

        Return False when timeout expires, otherwise True once the target records
        have been processed. A timeout starts a writer even in synchronous mode.
        A sink that raises is reported to stderr and skipped; the remaining sinks
        still receive the batch. Processing completion is not delivery success.
        """
        if timeout is not None:
            timeout = _nonnegative_interval("timeout", timeout)
        if self._on_writer_thread():
            return True
        deadline = None if timeout is None else time.monotonic() + timeout
        worker = self._worker
        if worker is None or not worker.is_alive():
            if timeout is None:
                self._write_pending()
                return True
            self._ensure_worker(force=True)
            worker = self._worker
        with self._lock:
            target = self._seq
            if self._written_seq >= target and not self._buffer and not self._dropped:
                return True
            self._wake.set()
            while self._written_seq < target:
                if self._worker is not worker or not worker.is_alive():
                    break  # the worker stopped mid-wait: finish the job here
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return False
                self._progress_waiters += 1
                try:
                    self._progress.wait(
                        timeout=_WAIT_SLICE if remaining is None else min(_WAIT_SLICE, remaining)
                    )
                finally:
                    self._progress_waiters -= 1
            else:
                return True
        # A stopped worker is restarted for bounded flushes rather than falling
        # through to an unbounded write on the waiting caller.
        if deadline is not None:
            return self.flush(timeout=max(0.0, deadline - time.monotonic()))
        self._write_pending()
        return True

    def _write_to_sink(self, sink: BaseSink, items: list[Record]) -> None:
        attempts = self.retry_attempts if self.failure_policy == "retry" else 0
        for attempt in range(attempts + 1):
            try:
                sink.write_batch(items)
                return
            except Exception:
                with self._lock:
                    self._sink_failures += 1
                    self._last_error_time = time.time()
                    self._last_error = f"{type(sink).__name__}.write_batch"
                if attempt < attempts:
                    time.sleep(self.retry_backoff * (2**attempt))
                    continue
                if self.failure_policy == "disable":
                    with self._lock:
                        self._disabled_sink_ids.add(id(sink))
                _report_internal_error(self._last_error)

    # -- fork safety --------------------------------------------------------

    def _before_fork(self) -> None:
        """Join the writer so the process is single-threaded across ``fork()``.

        Two reasons: a live thread's locks would be inherited by the child in an
        arbitrary state, and merely *having* a background thread makes CPython warn
        that ``fork()`` may deadlock -- a warning an application should not inherit
        just because it imported a logging library. The next :meth:`push` restarts it.

        Sinks stay open: closing a file sink can mean compressing archives, which has
        no place in front of ``fork()``. A child reopens its files rather than using
        the inherited ones (``FileSink`` checks the process id).
        """
        # Fork must not continue with a live writer: sink locks/stream buffers would
        # be inherited in an unrecoverable state. Unlike shutdown, this must join.
        self._halt(flush=False, timeout=None, close_sinks=False)

    def _after_fork_in_parent(self) -> None:
        self._ensure_worker()

    def _after_fork(self) -> None:
        """Reset dispatcher state in a freshly forked child.

        The child inherits a copy of the parent's buffer -- which the parent will
        flush itself, so emitting it here too would duplicate every record.
        """
        self._init_locks()
        self._buffer = deque(maxlen=self._capacity)
        self._written_seq = self._seq
        self._dropped = 0
        self._reset_drop_span()
        self._worker = None
        self._flush_requested = False
        self._stop = threading.Event()
        self._disabled_sink_ids = set()


SINK = DispatcherSink()


def configure(
    sinks: list[BaseSink],
    *,
    flush_threshold: int | None = None,
    flush_interval: float | None = None,
    overflow_policy: str | None = None,
    failure_policy: str | None = None,
    retry_attempts: int | None = None,
    retry_backoff: float | None = None,
    block_timeout: float | bool | None = None,
    urgent_level: str | bool | None = None,
) -> None:
    """Configure the global dispatcher. None leaves settings unchanged.

    ``block_timeout=False`` restores an unlimited wait; ``urgent_level=False``
    disables early flushing. Old records are drained to the old sinks first.
    """
    SINK.reconfigure(
        sinks,
        flush_threshold=flush_threshold,
        flush_interval=flush_interval,
        overflow_policy=overflow_policy,
        failure_policy=failure_policy,
        retry_attempts=retry_attempts,
        retry_backoff=retry_backoff,
        block_timeout=block_timeout,
        urgent_level=urgent_level,
    )


def shutdown(timeout: float | None = 5.0) -> bool:
    """Stop the global worker and flush records; false means the worker timed out."""
    return SINK.stop(timeout=timeout)


# Join the flusher and drain anything still buffered when the interpreter exits.
atexit.register(SINK.stop)

if hasattr(os, "register_at_fork"):  # pragma: no branch - absent only on Windows
    os.register_at_fork(
        before=SINK._before_fork,
        after_in_parent=SINK._after_fork_in_parent,
        after_in_child=SINK._after_fork,
    )
