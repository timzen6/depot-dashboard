"""Regression tests for domain imports and the lightweight dashboard read path."""

import ast
import subprocess
import sys
from pathlib import Path

import pytest

import src.app.logic.data_loader as data_loader_module
import src.core.admin_engine as admin_engine_module
from src.config.models import Portfolio, PortfoliosConfig, PortfolioType
from src.config.settings import AppSettings, Config, UniverseConfig

ROOT = Path(__file__).parents[1]
SRC_ROOT = ROOT / "src"


def _is_app_module(module: str) -> bool:
    return module == "src.app" or module.startswith("src.app.")


def _is_type_checking(test: ast.expr) -> bool:
    return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
        isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
    )


def _resolve_from_module(path: Path, node: ast.ImportFrom) -> str:
    if node.level == 0:
        return node.module or ""

    package_parts = ("src", *path.relative_to(SRC_ROOT).parent.parts)
    base_parts = package_parts[: len(package_parts) - node.level + 1]
    module_parts = node.module.split(".") if node.module else []
    return ".".join([*base_parts, *module_parts])


class _RuntimeAppImports(ast.NodeVisitor):
    def __init__(self, path: Path) -> None:
        self.path = path
        self.violations: list[str] = []

    def visit_If(self, node: ast.If) -> None:
        if _is_type_checking(node.test):
            for statement in node.orelse:
                self.visit(statement)
        else:
            self.generic_visit(node)

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if _is_app_module(alias.name):
                self._record(node.lineno, alias.name)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        module = _resolve_from_module(self.path, node)
        imported_modules = [module, *(f"{module}.{alias.name}" for alias in node.names)]
        for imported_module in imported_modules:
            if _is_app_module(imported_module):
                self._record(node.lineno, imported_module)
                break

    def _record(self, line: int, module: str) -> None:
        path = self.path.relative_to(ROOT)
        self.violations.append(f"{path}:{line}: runtime import of {module}")


@pytest.mark.parametrize("layer", ["core", "analysis", "etl"])
def test_domain_layers_do_not_runtime_import_app(layer: str) -> None:
    violations: list[str] = []
    for path in sorted((SRC_ROOT / layer).rglob("*.py")):
        visitor = _RuntimeAppImports(path)
        visitor.visit(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
        violations.extend(visitor.violations)

    assert not violations, "Domain layers must not import src.app at runtime:\n" + "\n".join(
        violations
    )


def test_stock_data_import_does_not_load_app_or_streamlit() -> None:
    code = (
        "import sys\n"
        "import src.core.stock_data\n"
        "assert 'streamlit' not in sys.modules\n"
        "assert not any(\n"
        "    name == 'src.app' or name.startswith('src.app.') for name in sys.modules\n"
        ")\n"
    )

    subprocess.run(
        [sys.executable, "-c", code],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )


def test_dashboard_loader_uses_loaded_config_without_admin_engine(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    portfolio = Portfolio(name="system", type=PortfolioType.WATCHLIST, positions=[])
    config = Config(
        universe=UniverseConfig(stocks=[], price_only=[]),
        settings=AppSettings(base_dir=tmp_path / "data"),
        portfolios=PortfoliosConfig(portfolios={"system": portfolio}),
    )
    monkeypatch.setattr(data_loader_module, "load_config", lambda _path: config)

    def fail_load_config() -> Config:
        raise AssertionError("Dashboard reads must not reload config through AdminEngine")

    monkeypatch.setattr(admin_engine_module, "load_config", fail_load_config)

    loader = data_loader_module.GlobalDataLoader(tmp_path / "config.yaml")

    assert set(loader.load_portfolios()) == {"system"}
    assert not hasattr(loader, "admin_engine")
