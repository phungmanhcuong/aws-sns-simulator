"""The docs must not drift: links resolve, the README example is the file it shows and prints what the README says,
every Python block in the guides runs, and the reference lists the operations the engine has."""
import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
PAGES = [ROOT / "README.md", ROOT / "CHANGELOG.md", ROOT / "CONTRIBUTING.md", ROOT / "SECURITY.md",
         *sorted((ROOT / "docs").glob("*.md"))]
GUIDES = ["README.md", "docs/getting-started.md", "docs/delivery.md", "docs/filter-policies.md", "docs/recipes.md",
          "docs/migrating.md", "docs/errors.md"]


def anchors(page: Path) -> set:
    return {re.sub(r"[^\w\- ]", "", h.strip().lower()).replace(" ", "-")
            for h in re.findall(r"^#+ (.+)$", page.read_text(), re.M)}


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.relative_to(ROOT).as_posix())
def test_links_and_images_resolve(page):
    text = page.read_text()
    for t in re.findall(r"\]\(([^)\s]+)\)", text) + re.findall(r'(?:src|srcset|href)="([^"]+)"', text):
        if t.startswith(("http://", "https://", "mailto:")):
            continue
        path, _, frag = t.partition("#")
        target = (page.parent / path).resolve() if path else page
        assert target.exists(), f"{page.name}: broken link {t}"
        if frag and target.suffix == ".md":
            assert frag in anchors(target), f"{page.name}: no anchor #{frag} in {target.name}"


def test_every_page_is_linked_from_the_readme():
    readme = (ROOT / "README.md").read_text()
    for page in (ROOT / "docs").glob("*.md"):
        assert f"docs/{page.name}" in readme, f"README does not link docs/{page.name}"


def test_readme_example_is_the_file_and_prints_what_the_readme_shows():
    text = (ROOT / "README.md").read_text()
    (ref, code), = re.findall(r"<!-- file: ([^ ]+) -->\n```python\n(.*?)\n```", text, re.S)
    assert code == (ROOT / ref).read_text().rstrip()
    (ref, shown), = re.findall(r"<!-- output: ([^ ]+) -->\n```text\n(.*?)\n```", text, re.S)
    run = subprocess.run([sys.executable, str(ROOT / ref)], capture_output=True, text=True, cwd=ROOT,
                         env={"PYTHONPATH": str(ROOT), "PATH": ""})
    assert run.returncode == 0, run.stderr[-1500:]
    assert run.stdout.rstrip() == shown


def test_reference_lists_exactly_the_operations_the_engine_has():
    from sns_simulator.engine import Engine
    have = {n[3:] for n in dir(Engine) if n.startswith("op_")}
    text = (ROOT / "docs" / "reference.md").read_text()
    section = text[text.index("## Operations"):text.index("## Behaviour covered")]
    listed = set(re.findall(r"`([A-Z][A-Za-z0-9]+)`", section)) - {"NotSimulated"}
    assert listed == have, f"only in docs: {sorted(listed - have)}; only in engine: {sorted(have - listed)}"


def test_the_version_is_the_same_everywhere():
    from sns_simulator import __version__
    assert f'version = "{__version__}"' in (ROOT / "pyproject.toml").read_text()
    assert f"## [{__version__}]" in (ROOT / "CHANGELOG.md").read_text()
    for page in ("README.md", "docs/getting-started.md"):
        assert f"@v{__version__}" in (ROOT / page).read_text(), page


def python_blocks(page: str) -> list:
    return re.findall(r"^```python\n(.*?)\n```", (ROOT / page).read_text(), re.S | re.M)


@pytest.mark.parametrize("page", GUIDES)
def test_every_python_block_runs(page, tmp_path):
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
