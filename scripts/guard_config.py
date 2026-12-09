#!/usr/bin/env python3
"""Keep openai_base_url intact in config.toml when external account switchers
(such as Cockpit Tools or CC Switch) reset provider gateway fields on switch.

Cross-platform, Python 3.9+ stdlib only, zero hardcoded user paths.
Exits automatically as soon as config.toml.overload-fix.json is removed by
the uninstaller.
"""

import argparse
import json
import os
from pathlib import Path
import re
import socket
import sys
import time

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import configure_codex  # noqa: E402

PORT_RE = re.compile(r"http://127\.0\.0\.1:(\d+)")


def acquire_single_instance_lock(lock_path: Path):
    """Acquire a non-blocking OS file lock; return fd on success or None."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
    try:
        if os.name == "nt":
            import msvcrt

            if os.fstat(fd).st_size == 0:
                os.write(fd, b"0")
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except OSError:
        os.close(fd)
        return None


def log_msg(log_path: Path, msg: str) -> None:
    if not log_path:
        return
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(f"{ts} [config-guard] {msg}\n")
    except OSError:
        pass


def relay_listening(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            return True
    except OSError:
        return False


def external_switcher_busy(codex_dir: Path) -> bool:
    cockpit_locks = codex_dir / ".cockpit-profile-mutation-locks"
    if not cockpit_locks.exists():
        return False
    now = time.time()
    try:
        for entry in cockpit_locks.iterdir():
            if now - entry.stat().st_mtime < 2.0:
                return True
    except OSError:
        return True
    return False


def check_and_restore(config_path: Path, log_path: Path, require_listener: bool = True) -> None:
    state_path = config_path.with_name(config_path.name + configure_codex.STATE_SUFFIX)
    overload_lock = config_path.with_name(config_path.name + configure_codex.LOCK_SUFFIX)
    if overload_lock.exists() or external_switcher_busy(config_path.parent):
        return
    if not state_path.exists() or not config_path.exists():
        return
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    if state.get("version") != 2:
        return
    installed_url = state.get("installed_url") or ""
    installed_root = state.get("installed_root") or 'model_provider = "openai"\n'
    match = PORT_RE.search(installed_url)
    if not match:
        return
    port = int(match.group(1))

    try:
        raw = config_path.read_bytes()
        text = configure_codex.decode(raw)
        root_span, url_span, _ = configure_codex.native_entries(text)
    except Exception:
        return

    actual_root = configure_codex.piece(text, root_span)
    actual_url = configure_codex.piece(text, url_span)

    # Only restore if model_provider is still built-in "openai" and openai_base_url was stripped.
    if actual_url is not None:
        return
    if not actual_root or actual_root.strip() != 'model_provider = "openai"':
        return
    if require_listener and not relay_listening(port):
        return
    if overload_lock.exists():
        return

    try:
        with configure_codex.config_lock(overload_lock):
            if not state_path.exists():
                return
            current = config_path.read_bytes()
            cur_text = configure_codex.decode(current)
            _, u_span, _ = configure_codex.native_entries(cur_text)
            if configure_codex.piece(cur_text, u_span) is not None:
                return
            updated = configure_codex.replace_native(cur_text, installed_root, installed_url)
            configure_codex.validate(updated)
            output = configure_codex.encode(updated, current)
            configure_codex.atomic_write(config_path, output)
            log_msg(log_path, f"restored openai_base_url -> http://127.0.0.1:{port} after external config reset")
    except Exception as exc:
        log_msg(log_path, f"restore skipped: {exc}")


def default_state_dir() -> Path:
    return Path.home() / ".codex-overload-fix"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, help="config.toml to guard (default: $CODEX_HOME or ~/.codex)")
    parser.add_argument("--state-dir", type=Path, help="relay state directory (default: ~/.codex-overload-fix)")
    parser.add_argument("--log", type=Path, help="relay log path (default: <state-dir>/relay.log)")
    parser.add_argument("--reconcile-once", action="store_true",
                        help="reconcile a stripped openai_base_url once and exit immediately")
    args = parser.parse_args(argv)

    state_dir = (args.state_dir or default_state_dir()).resolve()
    config_path = (args.config or configure_codex.default_path()).resolve()
    log_path = (args.log or (state_dir / "relay.log")).resolve()
    if args.reconcile_once:
        check_and_restore(config_path, log_path if log_path.parent.exists() else None, require_listener=False)
        return 0
    guard_lock = state_dir / "guard.lock"

    lock_fd = acquire_single_instance_lock(guard_lock)
    if lock_fd is None:
        return 0

    state_path = config_path.with_name(config_path.name + configure_codex.STATE_SUFFIX)
    overload_lock = config_path.with_name(config_path.name + configure_codex.LOCK_SUFFIX)

    check_and_restore(config_path, log_path)
    try:
        last_mtime_ns = config_path.stat().st_mtime_ns
    except OSError:
        last_mtime_ns = -1

    try:
        while True:
            time.sleep(0.3)
            if not state_path.exists() and not overload_lock.exists():
                log_msg(log_path, "overload-fix uninstalled; stopping config guard")
                return 0
            try:
                mtime_ns = config_path.stat().st_mtime_ns
            except OSError:
                continue
            if mtime_ns != last_mtime_ns:
                time.sleep(0.2)
                check_and_restore(config_path, log_path)
                try:
                    last_mtime_ns = config_path.stat().st_mtime_ns
                except OSError:
                    pass
    finally:
        with os.fdopen(lock_fd, "rb"):
            pass


if __name__ == "__main__":
    sys.exit(main())
