#!/usr/bin/env python3
"""Universal cross-platform uninstaller for Windows, macOS, and Linux."""

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
SCRIPTS = ROOT / "scripts"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", help="custom state directory passed at install time")
    parser.add_argument("--purge", action="store_true", help="also delete logs and state directory")
    parser.add_argument("--no-config", action="store_true", help="leave config.toml untouched")
    args = parser.parse_args(argv)

    plat = sys.platform
    if plat == "win32":
        cmd = [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(SCRIPTS / "uninstall.ps1"),
        ]
        if args.state_dir:
            cmd += ["-StateDir", args.state_dir]
        if args.purge:
            cmd.append("-Purge")
        if args.no_config:
            cmd.append("-NoConfig")
        return subprocess.call(cmd)

    if plat == "darwin":
        script = SCRIPTS / "uninstall-mac.sh"
    elif plat.startswith("linux"):
        script = SCRIPTS / "uninstall-linux.sh"
    else:
        print(f"Unsupported platform {plat!r}.", file=sys.stderr)
        return 1

    cmd = ["bash", str(script)]
    if args.state_dir:
        cmd += ["--state-dir", args.state_dir]
    if args.purge:
        cmd.append("--purge")
    if args.no_config:
        cmd.append("--no-config")
    return subprocess.call(cmd)


if __name__ == "__main__":
    sys.exit(main())
