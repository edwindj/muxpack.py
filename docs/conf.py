# Configuration file for the Sphinx documentation builder.
#
# For the full list of built-in configuration values, see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

import importlib.metadata
import shutil
import sys
from pathlib import Path

# Make the muxpack package importable when building docs.
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

# Sphinx only reads files below docs/, so use a copy of the example notebook.
shutil.copy(
    Path(__file__).parent.parent / "example" / "introduction.ipynb",
    Path(__file__).parent / "introduction.ipynb",
)

# -- Project information -----------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#project-information

project = "muxpack"
copyright = "2026, Edwin de Jonge, Jan van der Laan"
author = "Edwin de Jonge, Jan van der Laan"
release = importlib.metadata.version("muxpack")

# -- General configuration ---------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#general-configuration

extensions = [
    "myst_nb",
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "sphinx.ext.todo",
    "sphinx_rtd_theme",
]

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

language = "en"

# -- Autodoc configuration ---------------------------------------------------

autosummary_generate = True

autodoc_default_options = {
    "members": True,
    "undoc-members": False,
    "show-inheritance": True,
    "special-members": "__init__",
}

# Heavy C-extension dependencies may not always be available during builds;
# mock them so autodoc can still import and document the Python modules.
autodoc_mock_imports = ["scipy"]

# -- Notebook configuration --------------------------------------------------
# Notebooks are committed without output, and run during the build. An error in a
# notebook makes the build fail.

nb_execution_mode = "force"
nb_execution_raise_on_error = True
nb_execution_timeout = 120

# -- Napoleon (docstring) configuration --------------------------------------
# The project uses Google-style Args/Returns sections.

napoleon_google_docstring = True
napoleon_numpy_docstring = False
napoleon_include_init_with_doc = True
napoleon_use_param = False
napoleon_use_rtype = False

# -- Options for HTML output -------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#options-for-html-output

html_theme = "sphinx_rtd_theme"

html_theme_options = {
    "navigation_depth": 3,
    "titles_only": False,
}

html_static_path = []

# -- Options for todo extension ----------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/extensions/todo.html#configuration

todo_include_todos = True


# -- Docstring style -----------------------------------------------------------


def remove_dashes(app, what, name, obj, options, lines):
    """
    Remove the dashes before parameters and exceptions in docstrings.
    Napoleon does not know this style, and shows the dash as a part of the name.
    """
    in_section = False
    for i, line in enumerate(lines):
        if line and not line.startswith(" "):
            in_section = line in ("Args:", "Raises:")
        elif in_section and line.startswith("    - "):
            lines[i] = "    " + line[len("    - ") :]


def setup(app):
    # before napoleon, which has the default priority of 500
    app.connect("autodoc-process-docstring", remove_dashes, priority=400)
