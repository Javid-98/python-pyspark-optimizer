"""Terminal portability: ANSI colors on Windows, and output that never crashes on non-UTF-8 consoles."""

from __future__ import annotations

import os
import sys

# Characters sparkcheck prints, with ASCII stand-ins for consoles that can't show them (e.g. cp1252 on Windows).
ASCII_FALLBACK = {"│": "|", "·": "-", "…": "...", "²": "^2", "³": "^3", "→": "->", "—": "-", "–": "-"}


class _SafeWriter:
    """Wraps a text stream; if a string can't be encoded, swap in ASCII stand-ins instead of raising."""

    def __init__(self, stream):
        self._stream = stream

    def write(self, text: str) -> int:
        try:
            return self._stream.write(text)
        except UnicodeEncodeError:
            for a, b in ASCII_FALLBACK.items():
                text = text.replace(a, b)
            enc = getattr(self._stream, "encoding", None) or "ascii"
            return self._stream.write(text.encode(enc, "replace").decode(enc))

    def __getattr__(self, name):
        return getattr(self._stream, name)


def _can_encode(stream, sample: str = "".join(ASCII_FALLBACK)) -> bool:
    enc = getattr(stream, "encoding", None)
    if not enc:
        return True
    try:
        sample.encode(enc)
        return True
    except (UnicodeEncodeError, LookupError):
        return False


def setup_streams() -> None:
    for name in ("stdout", "stderr"):
        stream = getattr(sys, name)
        if stream is not None and not isinstance(stream, _SafeWriter) and not _can_encode(stream):
            setattr(sys, name, _SafeWriter(stream))


def _enable_windows_ansi(stream) -> bool:
    """Windows 10+ consoles understand ANSI colors once virtual-terminal processing is switched on."""
    try:
        import ctypes
        import msvcrt

        kernel32 = ctypes.windll.kernel32
        handle = msvcrt.get_osfhandle(stream.fileno())
        mode = ctypes.c_uint32()
        if not kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            return False
        ENABLE_VIRTUAL_TERMINAL_PROCESSING = 0x0004
        return bool(kernel32.SetConsoleMode(handle, mode.value | ENABLE_VIRTUAL_TERMINAL_PROCESSING))
    except Exception:  # noqa: BLE001 - any failure just means "no colors"
        return False


def supports_color(stream=None) -> bool:
    stream = stream or sys.stdout
    if "NO_COLOR" in os.environ or not (hasattr(stream, "isatty") and stream.isatty()):
        return False
    if os.name == "nt":
        return _enable_windows_ansi(stream)
    return os.environ.get("TERM") != "dumb"
