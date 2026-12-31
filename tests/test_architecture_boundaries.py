"""Regression tests for domain imports and the lightweight dashboard read path."""

import ast
import subprocess
import sys
from pathlib import Path

import pytest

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


def test_research_has_no_ui_imports() -> None:
    forbidden = (
        "src.app",
        "streamlit",
        "yfinance",
        "src.etl",
        "src.core.admin_engine",
        "src.core.portfolio_reader",
        "pymupdf",
        "fitz",  # "fitz" is PyMuPDF's legacy top-level module alias
        "openai",
    )
    violations: list[str] = []
    for path in sorted((SRC_ROOT / "research").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                module = _resolve_from_module(path, node)
                modules = [module, *(f"{module}.{alias.name}" for alias in node.names)]
            else:
                continue
            for module in modules:
                if any(module == root or module.startswith(f"{root}.") for root in forbidden):
                    violations.append(f"{path.relative_to(ROOT)}:{node.lineno}: {module}")
    assert not violations, (
        "Research must stay independent of UI, ETL and portfolios:\n" + "\n".join(violations)
    )


@pytest.mark.parametrize("layer", ["app", "mcp_server"])
def test_read_layers_have_no_pdf_or_llm_imports(layer: str) -> None:
    forbidden = ("pymupdf", "fitz", "openai")
    violations: list[str] = []
    for path in sorted((SRC_ROOT / layer).rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                module = _resolve_from_module(path, node)
                modules = [module, *(f"{module}.{alias.name}" for alias in node.names)]
            else:
                continue
            for module in modules:
                if any(module == root or module.startswith(f"{root}.") for root in forbidden):
                    violations.append(f"{path.relative_to(ROOT)}:{node.lineno}: {module}")
    assert not violations, "Read layers must not import PDF/LLM packages:\n" + "\n".join(violations)


def test_read_service_imports_do_not_load_app_or_streamlit() -> None:
    code = (
        "import sys\n"
        "import src.core.stock_data\n"
        "from src.research import context, dcf, universe\n"
        "assert 'streamlit' not in sys.modules\n"
        "assert not any(\n"
        "    name.split('.')[0] in {'pymupdf', 'fitz', 'openai'} for name in sys.modules\n"
        ")\n"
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


def test_mcp_server_imports_do_not_load_ui_etl_or_portfolios() -> None:
    code = (
        "import sys\n"
        "import src.mcp_server\n"
        "import src.mcp_server.server\n"
        "forbidden = (\n"
        "    'streamlit', 'yfinance', 'src.app', 'src.etl',\n"
        "    'src.core.admin_engine', 'src.core.portfolio_reader',\n"
        "    'pymupdf', 'fitz', 'openai',\n"
        ")\n"
        "assert not any(\n"
        "    name == root or name.startswith(f'{root}.')\n"
        "    for name in sys.modules for root in forbidden\n"
        ")\n"
    )

    subprocess.run(
        [sys.executable, "-c", code],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )


def test_curated_builder_imports_without_extract_runtime() -> None:
    code = (
        "import sys\n"
        "import src.etl.curated_builder\n"
        "import src.etl.extraction_models\n"
        "forbidden = (\n"
        "    'pymupdf', 'fitz', 'openai',\n"
        "    'src.etl.report_extractor', 'src.etl.pdf_slicer', 'src.etl.llm_client',\n"
        ")\n"
        "assert not any(\n"
        "    name == root or name.startswith(f'{root}.')\n"
        "    for name in sys.modules for root in forbidden\n"
        ")\n"
    )
    subprocess.run(
        [sys.executable, "-c", code], cwd=ROOT, check=True, capture_output=True, text=True
    )


def test_read_loading_has_no_ui_or_write_dependencies(tmp_path: Path) -> None:
    code = """
import sys
from datetime import date
from pathlib import Path

import polars as pl

from src.config.landing_page import LandingPageConfig
from src.config.settings import load_config
from src.core.portfolio_reader import PortfolioReader
from src.research.dataset import load_market_dataset

root = Path(sys.argv[1])
config_path = root / 'config.yaml'
config = load_config(config_path)
settings = config.settings
settings.metadata_dir.mkdir(parents=True)
settings.prices_dir.mkdir()
pl.DataFrame({'ticker': ['TEST'], 'name': ['Test Co']}).write_parquet(
    settings.metadata_dir / 'asset_metadata.parquet'
)
pl.DataFrame({'ticker': ['TEST'], 'date': [date(2026, 9, 30)], 'close': [10.0]}).write_parquet(
    settings.prices_dir / 'TEST.parquet'
)
before = sorted(root.rglob('*'))
assert set(PortfolioReader(root / 'missing', config).get_all_portfolios()) == {'system'}
data = load_market_dataset(settings, LandingPageConfig())
assert data.prices['ticker'].to_list() == ['TEST']
assert not any(n.split('.')[0] == 'streamlit' or n.startswith('src.app') for n in sys.modules)

from src.app.logic.data_loader import load_dashboard_data

dashboard = load_dashboard_data(config_path)
assert set(dashboard.portfolios) == {'system', 'user'}
assert dashboard.open_tickers == {'system': [], 'user': ['TEST']}
assert 'src.core.admin_engine' not in sys.modules
assert not any(n.split('.')[0] == 'yfinance' or n.startswith('src.etl') for n in sys.modules)
assert not any(n.split('.')[0] in {'pymupdf', 'fitz', 'openai'} for n in sys.modules)
assert sorted(root.rglob('*')) == before
"""
    (tmp_path / "config.yaml").write_text(
        "universe: {stocks: [TEST], price_only: []}\n"
        f"settings: {{base_dir: '{tmp_path / 'market'}', "
        f"curated_dir: '{tmp_path / 'curated' / 'annual'}'}}\n",
        encoding="utf-8",
    )
    (tmp_path / "portfolios.yaml").write_text(
        "portfolios: {system: {type: watchlist, positions: []}}\n", encoding="utf-8"
    )
    (tmp_path / "user_portfolios.yaml").write_text(
        "portfolios: {user: {type: watchlist, positions: [{ticker: TEST}]}}\n", encoding="utf-8"
    )
    result = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path)], cwd=ROOT, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
