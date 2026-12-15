#!/usr/bin/env python3
# Copyright (c) 2026, Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl/
"""Report which sign-in method one OCI config profile is set up for.

Reads key names only and never prints a config value.
"""

from __future__ import annotations

import argparse
import configparser
import json
import os
from pathlib import Path
from typing import Optional

DEFAULT_SECTION = "DEFAULT"
# Keys only an API-key profile has; `oci session authenticate` never writes `user`.
API_KEY_MARKER = "user"
TOKEN_MARKER = "security_token_file"


def resolve_config_file(config_file: Optional[str] = None) -> Path:
    """Return the OCI config path the OCI CLI itself would use."""
    chosen = config_file or os.environ.get("OCI_CLI_CONFIG_FILE") or "~/.oci/config"
    return Path(chosen).expanduser()


def _section_keys(parser: configparser.RawConfigParser, name: str) -> set[str]:
    return set(parser[name].keys()) if parser.has_section(name) else set()


def profile_type(profile: str, config_file: Optional[str] = None) -> str:
    """Return security_token, api_key, other, missing, or unreadable."""
    path = resolve_config_file(config_file)
    try:
        if not path.is_file():
            return "missing"
    except OSError:
        # For example a sandbox that denies access to the OCI config directory.
        return "unreadable"
    # Keep [DEFAULT] a plain section so the profile's own keys stay separate.
    parser = configparser.RawConfigParser(
        default_section="\x00no-default\x00", interpolation=None, strict=False
    )
    try:
        # Only key names are used, so undecodable bytes in a value (for
        # example a Windows ANSI-encoded comment) must not block the check.
        with path.open(encoding="utf-8-sig", errors="replace") as handle:
            parser.read_file(handle)
    except (OSError, configparser.Error):
        return "unreadable"
    if not parser.has_section(profile):
        return "missing"
    own = _section_keys(parser, profile)
    if TOKEN_MARKER in own:
        return "security_token"
    inherited = set() if profile == DEFAULT_SECTION else _section_keys(parser, DEFAULT_SECTION)
    merged = own | inherited
    # A `user` key marks an API-key profile.
    if API_KEY_MARKER in merged:
        return "api_key"
    if TOKEN_MARKER in merged:
        return "security_token"
    return "other"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Report the sign-in method of one OCI config profile."
    )
    parser.add_argument("--profile", required=True)
    parser.add_argument("--config-file")
    args = parser.parse_args()
    result = {
        "profile": args.profile,
        "profileType": profile_type(args.profile, args.config_file),
    }
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
