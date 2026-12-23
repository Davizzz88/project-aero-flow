"""Check the bilingual guides against local files and public entry points."""

import argparse
import re
from pathlib import Path
from urllib.parse import unquote, urlsplit

from aeroflow.api import create_app
from aeroflow.cli import _parser
from aeroflow.validation.profile import FLIGHT_COLUMNS

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
MAPS = DOCS / "html"
INTERFACES = MAPS / "assets" / "interfaces.js"


def test_guide_translations_and_navigation() -> None:
    english = {p.name for p in (DOCS / "en").glob("*.md")}
    portuguese = {p.name for p in (DOCS / "pt-BR").glob("*.md")}
    assert english == portuguese
    assert "architecture-decisions.md" in english
    for lang, other, readme, page, alternate in (
        ("en", "pt-BR", "README.md", "data-flow.html", "fluxo-de-dados.html"),
        ("pt-BR", "en", "README.pt-BR.md", "fluxo-de-dados.html", "data-flow.html"),
    ):
        index = (ROOT / readme).read_text(encoding="utf-8")
        assert f"(docs/html/{page})" in index
        html = (MAPS / page).read_text(encoding="utf-8")
        assert f'lang="{lang}"' in html
        assert f'href="{alternate}"' in html
        for name in english:
            assert f"(docs/{lang}/{name})" in index
            guide = (DOCS / lang / name).read_text(encoding="utf-8")
            assert f'href="../{other}/{name}"' in guide


def test_local_documentation_links() -> None:
    pages = [
        *ROOT.glob("README*.md"),
        *(DOCS / "en").glob("*.md"),
        *(DOCS / "pt-BR").glob("*.md"),
        *MAPS.glob("*.html"),
    ]
    for page in pages:
        content = page.read_text(encoding="utf-8")
        for link in re.findall(r'(?:\]\(|(?:href|src)=")([^)"\n]+)', content):
            url = urlsplit(link)
            if url.scheme or url.netloc:
                continue
            target = page.parent / unquote(url.path) if url.path else page
            assert target.exists(), (page, link)
            if not url.fragment:
                continue
            fragment = unquote(url.fragment)
            text = target.read_text(encoding="utf-8")
            if target.suffix == ".html":
                assert f'id="{fragment}"' in text, (page, link)
            elif target.suffix == ".md":
                headings = re.findall(r"^#+ (.+)$", text, re.MULTILINE)
                assert fragment in {
                    re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-")
                    for title in headings
                }, (page, link)


def test_map_csv_columns_match_profile() -> None:
    source = (MAPS / "assets" / "guide-data.js").read_text(encoding="utf-8")
    columns = source.split("const columns =", 1)[1].split("]", 1)[0]
    assert tuple(re.findall(r'"(\w+)"', columns)) == FLIGHT_COLUMNS


def test_map_api_modes_match_openapi(tmp_path: Path) -> None:
    source = INTERFACES.read_text(encoding="utf-8")
    writable, shared = source.split("const shared =", 1)
    shared = shared.split("const commands =", 1)[0]
    for app, section in (
        (create_app(batches=[]), shared),
        (create_app(data_root=tmp_path), writable + shared),
    ):
        documented = re.findall(r'"([A-Z]+)",\s*"(/[^"]+)"', section)
        assert {(method, "/api/v1" + path) for method, path in documented} == {
            (method.upper(), path)
            for path, methods in app.openapi()["paths"].items()
            for method in methods
        }


def test_map_cli_commands_match_parser() -> None:
    source = INTERFACES.read_text(encoding="utf-8")
    commands = source.split("const commands =", 1)[1].split("const functions =", 1)[0]
    documented = re.findall(r'""\s*,\s*"([\w-]+)', commands)
    parser = _parser()
    subcommands = next(
        action
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    assert set(documented) == set(subcommands.choices)
