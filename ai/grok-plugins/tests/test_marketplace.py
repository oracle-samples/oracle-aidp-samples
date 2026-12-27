# Copyright (c) 2026, Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl/
"""Checks for the repository-root Grok Build marketplace index.

Run from the repository root:

    python3 -m unittest discover -s ai/grok-plugins/tests
"""
from __future__ import annotations

import json
import re
import unittest
from pathlib import Path


GROK_PLUGINS = Path(__file__).resolve().parents[1]
REPO = GROK_PLUGINS.parents[1]
MARKETPLACE = REPO / ".grok-plugin" / "marketplace.json"
README = GROK_PLUGINS / "README.md"


def load_index() -> dict:
    return json.loads(MARKETPLACE.read_text(encoding="utf-8"))


class MarketplaceIndexTest(unittest.TestCase):
    def test_index_identity(self) -> None:
        index = load_index()
        self.assertEqual(index["name"], "oracle-aidp-grok")
        self.assertTrue(index["plugins"])

    def test_plugin_names_are_unique_and_valid(self) -> None:
        names = [plugin["name"] for plugin in load_index()["plugins"]]
        self.assertEqual(len(names), len(set(names)))
        for name in names:
            self.assertRegex(name, r"^[a-z0-9][a-z0-9-]{0,63}$")

    def test_sources_are_pinned_remote_references(self) -> None:
        # Plugins are referenced from the repository that maintains them, pinned
        # to a full commit, so no plugin code is copied into this repository.
        for plugin in load_index()["plugins"]:
            with self.subTest(plugin=plugin["name"]):
                source = plugin["source"]
                self.assertIsInstance(source, dict)
                self.assertEqual(source["source"], "url")
                self.assertRegex(source["url"], r"^https://github\.com/[\w.-]+/[\w.-]+\.git$")
                self.assertRegex(source["sha"], r"^[0-9a-f]{40}$")
                if "path" in source:
                    self.assertFalse(source["path"].startswith(("/", ".")), source["path"])
                    self.assertNotIn("..", Path(source["path"]).parts)

    def test_entries_have_description_and_version(self) -> None:
        for plugin in load_index()["plugins"]:
            with self.subTest(plugin=plugin["name"]):
                self.assertGreater(len(plugin.get("description", "")), 20)
                self.assertRegex(plugin.get("version", ""), r"^\d+\.\d+\.\d+$")

    def test_readme_lists_every_plugin(self) -> None:
        readme = README.read_text(encoding="utf-8")
        for plugin in load_index()["plugins"]:
            self.assertIn(f"`{plugin['name']}`", readme)

    def test_no_plugin_code_vendored_here(self) -> None:
        manifests = [p for p in GROK_PLUGINS.rglob("plugin.json")]
        self.assertEqual(manifests, [], "plugin code belongs in the repository that maintains it")


if __name__ == "__main__":
    unittest.main()
