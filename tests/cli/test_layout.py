import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent


def _imported_top_packages(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    pkgs: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                pkgs.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            pkgs.add(node.module.split(".", 1)[0])
    return pkgs


def test_server_and_cli_packages_do_not_import_each_other() -> None:
    server_dir = ROOT / "syncforge"
    cli_dir = ROOT / "syncforge_cli"

    for py in server_dir.rglob("*.py"):
        assert "syncforge_cli" not in _imported_top_packages(py), (
            f"Server module {py} must not import syncforge_cli"
        )

    for py in cli_dir.rglob("*.py"):
        assert "syncforge" not in _imported_top_packages(py), (
            f"CLI module {py} must not import syncforge"
        )
