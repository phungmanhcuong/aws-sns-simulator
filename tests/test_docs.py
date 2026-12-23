"""The docs must not drift: links resolve, the README example is the file it shows and prints what the README says,
every Python block in the guides runs, and the reference lists the operations the engine has.

Written as stories (mockkit): Given / When / Then."""
import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from mockkit.story import feature

ROOT = Path(__file__).resolve().parent.parent
PAGES = [ROOT / "README.md", ROOT / "CHANGELOG.md", ROOT / "CONTRIBUTING.md", ROOT / "SECURITY.md",
         *sorted((ROOT / "docs").glob("*.md"))]
GUIDES = ["README.md", "docs/getting-started.md", "docs/delivery.md", "docs/filter-policies.md", "docs/recipes.md",
          "docs/migrating.md", "docs/errors.md"]


pytestmark = feature("Documentation")


def anchors(page: Path) -> set:
    return {re.sub(r"[^\w\- ]", "", h.strip().lower()).replace(" ", "-")
            for h in re.findall(r"^#+ (.+)$", page.read_text(), re.M)}


def broken(page: Path) -> list:
    """The links and images of a page that lead nowhere."""
    text, bad = page.read_text(), []
    for t in re.findall(r"\]\(([^)\s]+)\)", text) + re.findall(r'(?:src|srcset|href)="([^"]+)"', text):
        if t.startswith(("http://", "https://", "mailto:")):
            continue
        path, _, frag = t.partition("#")
        target = (page.parent / path).resolve() if path else page
        if not target.exists() or (frag and target.suffix == ".md" and frag not in anchors(target)):
            bad.append(t)
    return bad


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.relative_to(ROOT).as_posix())
def test_links_and_images_resolve(story, page):
    """Every link and image of a page leads somewhere."""
    story.given(f"the page {page.name}")
    with story.when("its links, anchors and images are followed") as followed:
        followed.value = broken(page)
    with story.then("none is broken"):
        assert followed.value == []


def test_readme_example_is_the_file_and_prints_what_the_readme_shows(story):
    """A reader who copies the README example gets the output the README shows."""
    story.given("the README's example and the output it shows")
    text = (ROOT / "README.md").read_text()
    (ref, code), = re.findall(r"<!-- file: ([^ ]+) -->\n```python\n(.*?)\n```", text, re.S)
    (_, shown), = re.findall(r"<!-- output: ([^ ]+) -->\n```text\n(.*?)\n```", text, re.S)
    with story.when("the example file is run") as run:
        run.value = subprocess.run([sys.executable, str(ROOT / ref)], capture_output=True, text=True, cwd=ROOT,
                                   env={"PYTHONPATH": str(ROOT), "PATH": ""})
    with story.then("the example in the README is that file"):
        assert code == (ROOT / ref).read_text().rstrip()
    with story.then("it runs and prints what the README shows"):
        assert run.value.returncode == 0, run.value.stderr[-1500:]
        assert run.value.stdout.rstrip() == shown


def test_every_page_is_linked_from_the_readme(story):
    """No page is hidden: the README leads to each."""
    story.given("the pages of docs/")
    readme = (ROOT / "README.md").read_text()
    with story.then("the README links all of them"):
        assert [p.name for p in (ROOT / "docs").glob("*.md") if f"docs/{p.name}" not in readme] == []


def test_reference_lists_exactly_the_operations_the_engine_has(story):
    """The reference neither promises an operation that is missing nor hides one that works."""
    story.given("the operations the engine has")
    from sns_simulator.engine import Engine
    have = {n[3:] for n in dir(Engine) if n.startswith("op_")}
    with story.when("the operations named in docs/reference.md are collected") as listed:
        text = (ROOT / "docs" / "reference.md").read_text()
        section = text[text.index("## Operations"):text.index("## Behaviour covered")]
        listed.value = set(re.findall(r"`([A-Z][A-Za-z0-9]+)`", section)) - {"NotSimulated"}
    with story.then("both lists are the same"):
        assert listed.value == have


def test_the_version_is_the_same_everywhere(story):
    """The install command names the version the package has."""
    from sns_simulator import __version__
    story.given(f"the version {__version__} of the package")
    with story.then("pyproject.toml and the changelog have it"):
        assert f'version = "{__version__}"' in (ROOT / "pyproject.toml").read_text()
        assert f"## [{__version__}]" in (ROOT / "CHANGELOG.md").read_text()
    with story.then("the install commands ask for it"):
        assert [p for p in ("README.md", "docs/getting-started.md") if f"@v{__version__}" not in (ROOT / p).read_text()] == []


def python_blocks(page: str) -> list:
    return re.findall(r"^```python\n(.*?)\n```", (ROOT / page).read_text(), re.S | re.M)


def run_blocks(page, tmp_path):
    """Blocks of one page share a namespace, in order. A block that defines test_ functions is run by pytest with
    the package's fixtures."""
    shared: dict = {}
    blocks = python_blocks(page)
    assert blocks, f"{page} has no Python blocks"
    for i, code in enumerate(blocks):
        if "from moto import" in code and importlib.util.find_spec("moto") is None and "find_spec" not in code:
            continue
        if re.search(r"^def test_", code, re.M):
            path = tmp_path / f"test_block_{i}.py"
            path.write_text(code + "\n")
            from conftest import PLUGIN_INSTALLED
            plugin = [] if PLUGIN_INSTALLED else ["-p", "sns_simulator.pytest_plugin"]
            run = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *plugin, str(path)],
                                 capture_output=True, text=True, cwd=tmp_path,
                                 env={**os.environ, "PYTHONPATH": str(ROOT)})
            assert run.returncode == 0, f"{page} block {i}:\n{run.stdout[-1500:]}"
            continue
        exec(compile(code, f"{page}#block{i}", "exec"), shared)


@pytest.mark.parametrize("page", GUIDES)
def test_every_python_block_runs(story, page, tmp_path):
    """Each example of a guide can be copied and works."""
    story.given(f"the Python blocks of {page}")
    with story.when("they are run in order") as run:
        run_blocks(page, tmp_path)
        run.value = "ran"
    with story.then("none fails"):
        assert run.value == "ran"
