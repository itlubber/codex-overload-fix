#!/usr/bin/env python3
"""Universal cross-platform installer for Windows, macOS, and Linux.

Detects the current OS and dispatches to the native platform installer:
  - Windows -> scripts/install.ps1
  - macOS   -> scripts/install-mac.sh
  - Linux   -> scripts/install-linux.sh

Accepts unified flags across all three platforms:
  --port PORT
  --proxy URL
  --no-proxy
  --state-dir DIR
  --no-autostart
  --no-config
  --no-config-guard
  --linger          (Linux only)
  --dry-run         (macOS / Linux)
"""

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
SCRIPTS = ROOT / "scripts"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, help="local relay port (default: 8787, auto-picks free port if omitted)")
    parser.add_argument("--proxy", help="upstream HTTP proxy URL (default: auto-detect system/env proxy)")
    parser.add_argument("--no-proxy", action="store_true", help="disable upstream proxy and connect directly")
    parser.add_argument("--state-dir", help="custom directory for logs and launchers")
    parser.add_argument("--no-autostart", action="store_true", help="do not register login autostart")
    parser.add_argument("--no-config", action="store_true", help="do not edit config.toml automatically")
    parser.add_argument("--no-config-guard", action="store_true", help="disable automatic config.toml restoration")
    parser.add_argument("--linger", action="store_true", help="enable loginctl linger (Linux only)")
    parser.add_argument("--dry-run", action="store_true", help="print service definition without installing (macOS/Linux)")
    args = parser.parse_args(argv)

    plat = sys.platform
    if plat == "win32":
        cmd = [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(SCRIPTS / "install.ps1"),
        ]
        if args.port is not None:
            cmd += ["-Port", str(args.port)]
        if args.proxy:
            cmd += ["-Proxy", args.proxy]
        if args.no_proxy:
            cmd.append("-NoProxy")
        if args.state_dir:
            cmd += ["-StateDir", args.state_dir]
        if args.no_autostart:
            cmd.append("-NoAutostart")
        if args.no_config:
            cmd.append("-NoConfig")
        if args.no_config_guard:
            cmd.append("-NoConfigGuard")
        return subprocess.call(cmd)

    if plat == "darwin":
        script = SCRIPTS / "install-mac.sh"
    elif plat.startswith("linux"):
        script = SCRIPTS / "install-linux.sh"
    else:
        print(f"Unsupported platform {plat!r}; run python3 relay/relay.py manually.", file=sys.stderr)
        return 1

    cmd = ["bash", str(script), "--python-path", sys.executable]
    if args.port is not None:
        cmd += ["--port", str(args.port)]
    if args.proxy:
        cmd += ["--proxy", args.proxy]
    if args.no_proxy:
        cmd.append("--no-proxy")
    if args.state_dir:
        cmd += ["--state-dir", args.state_dir]
    if args.no_autostart:
        cmd.append("--no-autostart")
    if args.no_config:
        cmd.append("--no-config")
    if args.no_config_guard:
        cmd.append("--no-config-guard")
    if args.linger and plat.startswith("linux"):
        cmd.append("--linger")
    if args.dry_run:
        cmd.append("--dry-run")
    return subprocess.call(cmd)


if __name__ == "__main__":
    sys.exit(main())
