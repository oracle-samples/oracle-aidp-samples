# Copyright (c) 2026, Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl/
"""Structural checks for the Oracle AI Data Platform plugin for Grok Build.

Run from the repository root:

    python3 -m unittest discover -s ai/grok-plugins/oracle-aidp/tests
"""
from __future__ import annotations

import json
import py_compile
import re
import tempfile
import unittest
from pathlib import Path


PLUGIN = Path(__file__).resolve().parents[1]
REPO = PLUGIN.parents[2]
MANIFEST = PLUGIN / ".grok-plugin" / "plugin.json"
MARKETPLACE = REPO / ".grok-plugin" / "marketplace.json"
SKILLS = ("aidp-cli", "aidp-setup-local")
COMMANDS = ("setup", "doctor")
IGNORED = {"__pycache__", ".DS_Store"}
LINK = re.compile(r"\]\(([^)#\s]+)(?:#[^)]*)?\)")


def frontmatter(path: Path) -> dict[str, str]:
    text = path.read_text()
    if not text.startswith("---\n"):
        return {}
    block = text[4:text.index("\n---", 4)]
    fields = {}
    for line in block.splitlines():
        key, sep, value = line.partition(":")
        if sep and not line.startswith(" "):
            fields[key.strip()] = value.strip().strip('"')
    return fields


def plugin_files(pattern: str) -> list[Path]:
    return [p for p in sorted(PLUGIN.rglob(pattern)) if not IGNORED.intersection(p.parts)]


class ManifestTest(unittest.TestCase):
    def test_manifest_fields(self) -> None:
        manifest = json.loads(MANIFEST.read_text())
        self.assertEqual(manifest["name"], "oracle-aidp")
        self.assertRegex(manifest["version"], r"^\d+\.\d+\.\d+$")
        self.assertIn("Grok", manifest["description"])
        self.assertEqual(manifest["license"], "UPL-1.0")
        self.assertTrue((PLUGIN / manifest["icon"]).is_file())

    def test_marketplace_points_to_this_plugin(self) -> None:
        manifest = json.loads(MANIFEST.read_text())
        index = json.loads(MARKETPLACE.read_text())
        self.assertEqual(index["name"], "oracle-aidp-grok")
        entries = [p for p in index["plugins"] if p["name"] == manifest["name"]]
        self.assertEqual(len(entries), 1)
        self.assertEqual((REPO / entries[0]["source"]).resolve(), PLUGIN)
        self.assertEqual(entries[0].get("version", manifest["version"]), manifest["version"])

    def test_changelog_lists_manifest_version(self) -> None:
        version = json.loads(MANIFEST.read_text())["version"]
        self.assertIn(f"## [{version}]", (PLUGIN / "CHANGELOG.md").read_text())

    def test_required_files_present(self) -> None:
        for name in ("README.md", "LICENSE", "NOTICE", "CHANGELOG.md"):
            self.assertTrue((PLUGIN / name).is_file(), name)


class SkillsAndCommandsTest(unittest.TestCase):
    def test_skills_have_matching_name_and_description(self) -> None:
        for skill in SKILLS:
            fields = frontmatter(PLUGIN / "skills" / skill / "SKILL.md")
            self.assertEqual(fields.get("name"), skill)
            self.assertGreater(len(fields.get("description", "")), 40, skill)

    def test_commands_are_user_invoked_only(self) -> None:
        for command in COMMANDS:
            fields = frontmatter(PLUGIN / "commands" / f"{command}.md")
            self.assertTrue(fields.get("description"), command)
            self.assertEqual(fields.get("disable-model-invocation"), "true", command)

    def test_relative_links_resolve(self) -> None:
        for doc in plugin_files("*.md"):
            for target in LINK.findall(doc.read_text()):
                if re.match(r"^[a-z]+:", target):
                    continue
                resolved = (doc.parent / target).resolve()
                self.assertTrue(resolved.exists(), f"{doc.relative_to(PLUGIN)} -> {target}")
                if doc.parent != PLUGIN:
                    # Skills, references, and commands must stay inside the plugin,
                    # because Grok copies only the plugin folder when installing it.
                    self.assertTrue(resolved.is_relative_to(PLUGIN), f"{doc.relative_to(PLUGIN)} -> {target}")

    def test_helper_scripts_compile(self) -> None:
        scripts = plugin_files("*.py")
        self.assertTrue(scripts)
        with tempfile.TemporaryDirectory() as out:
            for index, script in enumerate(scripts):
                py_compile.compile(str(script), cfile=f"{out}/{index}.pyc", doraise=True)

    def test_bundled_json_is_valid(self) -> None:
        for path in plugin_files("*.json"):
            json.loads(path.read_text())


class NoIdentifiersTest(unittest.TestCase):
    PATTERNS = {
        "OCID": re.compile(r"ocid1\.[a-z0-9]+\.[a-z0-9-]+\.[a-z0-9-]*\.?[a-z0-9]{20,}"),
        "API key fingerprint": re.compile(r"\b(?:[0-9a-f]{2}:){15}[0-9a-f]{2}\b"),
        "private key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    }

    def test_no_tenancy_identifiers_or_secrets(self) -> None:
        for path in plugin_files("*"):
            if not path.is_file():
                continue
            text = path.read_text(errors="ignore")
            for label, pattern in self.PATTERNS.items():
                self.assertIsNone(pattern.search(text), f"{label} in {path.relative_to(PLUGIN)}")


if __name__ == "__main__":
    unittest.main()
