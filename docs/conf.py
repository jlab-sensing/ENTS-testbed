"""Sphinx configuration for the ENTS Testbed documentation."""

from __future__ import annotations

import sys
import tomllib
from pathlib import Path

HERE = Path(__file__).parent
PYPROJECT = HERE.parent / "pyproject.toml"

sys.path.insert(0, str((HERE.parent / "src").resolve()))

project = "ents-testbed"
author = "jLab in Smart Sensing at UCSC"
copyright = "2026, jLab in Smart Sensing at UCSC"

with PYPROJECT.open("rb") as f:
    release = tomllib.load(f)["project"]["version"]
version = release

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "myst_parser",
]

autosummary_generate = True

autodoc_default_options = {
    "members": True,
    "member-order": "bysource",
    "undoc-members": False,
    "show-inheritance": True,
}

napoleon_google_docstring = True
napoleon_numpy_docstring = False

myst_enable_extensions = ["colon_fence"]
myst_heading_anchors = 3

html_theme = "furo"
html_title = f"ENTS Testbed {release}"
html_static_path: list[str] = []

exclude_patterns = ["build", "_generated", "Thumbs.db", ".DS_Store"]
