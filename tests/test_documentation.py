"""Run the examples in the documentation, so that they cannot become outdated."""

import doctest
import importlib
import inspect
import pkgutil
import re
import shutil
import textwrap
from copy import copy
from pathlib import Path

import pytest

import muxpack

ROOT = Path(__file__).parent.parent
FLAGS = doctest.NORMALIZE_WHITESPACE | doctest.ELLIPSIS
SPECIAL = ["__init__", "__str__", "__copy__"]
MODULES = [
    importlib.import_module(f"muxpack.{module.name}")
    for module in pkgutil.iter_modules(muxpack.__path__)
]


def run(test: doctest.DocTest, clear_globs: bool = True) -> None:
    output: list[str] = []
    runner = doctest.DocTestRunner(optionflags=FLAGS)
    runner.run(test, out=output.append, clear_globs=clear_globs)
    assert runner.failures == 0, "".join(output)


def example_network() -> dict:
    """
    Run the concepts page, and return the variables that it defines.
    """
    text = (ROOT / "docs/concepts.rst").read_text(encoding="utf-8")
    test = doctest.DocTestParser().get_doctest(text, {}, "concepts.rst", None, 0)
    assert len(test.examples) > 5
    run(test, clear_globs=False)
    return test.globs


def documented_objects() -> dict[str, object]:
    """
    Find all public functions, classes and methods, by name.
    """
    objects = {"main": muxpack.main}
    for module in MODULES:
        for name, item in vars(module).items():
            if getattr(item, "__module__", None) != module.__name__:
                continue
            if name.startswith("_") or not (
                inspect.isclass(item) or inspect.isfunction(item)
            ):
                continue
            objects[f"{module.__name__}.{name}"] = item
            if inspect.isclass(item):
                for key, member in vars(item).items():
                    is_method = inspect.isfunction(member) or isinstance(
                        member, property
                    )
                    if is_method and (not key.startswith("_") or key in SPECIAL):
                        objects[f"{module.__name__}.{name}.{key}"] = member
    return objects


OBJECTS = documented_objects()
EXAMPLES = [
    test
    for module in MODULES
    for test in doctest.DocTestFinder().find(module)
    if test.examples
]


def test_concepts():
    assert {"edges", "vertices", "relationtypes", "ms", "m"} <= set(example_network())


@pytest.mark.parametrize("test", EXAMPLES, ids=lambda test: test.name)
def test_docstring_example(test, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    network = example_network()
    # the examples must not influence each other
    test.globs = {**network, "ms": copy(network["ms"])}
    run(test)


@pytest.mark.parametrize("page", ["index.rst", "usage.rst"])
def test_code_blocks(page, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    shutil.copytree(ROOT / "example", tmp_path / "example")
    text = (ROOT / "docs" / page).read_text(encoding="utf-8")
    blocks = re.findall(
        r"^\.\. code-block:: python\n\n((?:(?:\t.*)?\n)+)", text + "\n", re.MULTILINE
    )
    assert blocks
    variables: dict = {}
    for block in blocks:
        exec(textwrap.dedent(block), variables)


@pytest.mark.parametrize("name", OBJECTS)
def test_parameters_are_documented(name):
    item = OBJECTS[name]
    doc = inspect.getdoc(item)
    assert doc, "no docstring"
    if inspect.isclass(item) or isinstance(item, property):
        return

    parameters = set(inspect.signature(item).parameters) - {"self"}
    args = re.search(r"^Args:\n((?:[ ].*\n?|\n)*)", doc, re.MULTILINE)
    documented = re.findall(r"^ {4}- \**(\w+):", args[1], re.MULTILINE) if args else []
    assert set(documented) == parameters
