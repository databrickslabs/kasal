"""The app serves documentation pages from subfolders, and only markdown inside the docs folder."""

import ast
from pathlib import Path

APP_ROOT = Path(__file__).resolve().parents[3]
SOURCE = (APP_ROOT / "entrypoint.py").read_text()


def _docs_file():
    tree = ast.parse(SOURCE)
    node = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_docs_file"
    )
    scope: dict = {"Path": Path}
    exec(compile(ast.Module([node], []), "entrypoint.py", "exec"), scope)
    return scope["_docs_file"]


def _docs(tmp_path):
    docs = tmp_path / "frontend_static" / "docs"
    (docs / "powerbi").mkdir(parents=True)
    (docs / "MODELS.md").write_text("models")
    (docs / "powerbi" / "README.md").write_text("power bi")
    (docs / "notes.txt").write_text("not a page")
    (tmp_path / "frontend_static" / "secret.md").write_text("outside")
    return docs


def test_a_top_level_page_and_a_page_in_a_subfolder_are_served(tmp_path):
    docs = _docs(tmp_path)
    serve = _docs_file()
    assert serve(str(docs), "MODELS.md") == (docs / "MODELS.md").resolve()
    assert serve(str(docs), "powerbi/README.md") == (docs / "powerbi" / "README.md").resolve()


def test_what_is_not_a_page_of_the_docs_folder_is_not_served(tmp_path):
    docs = _docs(tmp_path)
    serve = _docs_file()
    assert serve(str(docs), "notes.txt") is None
    assert serve(str(docs), "missing.md") is None
    assert serve(str(docs), "powerbi") is None
    assert serve(str(docs), "../secret.md") is None
    assert serve(str(docs), "powerbi/../../secret.md") is None


def test_the_route_takes_a_path_with_folders():
    assert '@app.get("/docs/{filename:path}")' in SOURCE
