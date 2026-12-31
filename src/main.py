"""Quality Core - Main Entry Point with CLI Commands.

Supports:
- etl: Run data extraction and storage pipeline
- audit-history: Audit 20-year yfinance price and FX histories without writing data
- report extraction: Slice, extract, build, and verify curated annual reports
- snapshot: Create compressed backup snapshots
- restore: Restore data from snapshots
"""

import argparse
import shutil
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
from loguru import logger

from src.config.settings import load_config
from src.core.curated_models import normalize_ticker, promote_curated_reports
from src.data_mgmt.archiver import DataArchiver
from src.etl.history_audit import audit_history
from src.etl.orchestration import ETLOrchestrator
from src.etl.snapshot import make_snapshot

if TYPE_CHECKING:
    from src.config.settings import AppSettings

GOLDEN_COHORT: tuple[tuple[str, int], ...] = (
    ("V", 2026),
    ("SU.PA", 2021),
    ("RO.SW", 2024),
    ("6861.T", 2025),
)


def cmd_update_metadata(args: argparse.Namespace) -> None:
    """Refresh all requested metadata, relying on the pipeline's same-day skip."""
    logger.info("=== Updating Asset Metadata ===")
    config = load_config()
    total_tickers = config.all_tickers if getattr(args, "full", False) else config.portfolio_tickers
    ETLOrchestrator(config).update_metadata(total_tickers)


def cmd_etl_fundamentals(args: argparse.Namespace) -> None:
    """Run ETL pipeline for fundamentals only."""
    logger.info("=== Running Fundamentals ETL Pipeline ===")
    config = load_config()
    ETLOrchestrator(config).run_cli(
        full=getattr(args, "full", False),
        fundamentals_only=True,
        reset_tickers=set(getattr(args, "reset_ticker", [])),
    )
    logger.success("✅ ETL Pipeline for fundamentals completed successfully")


def cmd_etl(args: argparse.Namespace) -> None:
    """Run ETL pipeline for prices and fundamentals."""
    logger.info("=== Running ETL Pipeline ===")
    config = load_config()
    ETLOrchestrator(config).run_cli(
        full=getattr(args, "full", False),
        reset_tickers=set(getattr(args, "reset_ticker", [])),
    )
    logger.success("✅ ETL Pipeline completed successfully")


def cmd_audit_history(args: argparse.Namespace) -> None:
    """Audit fresh 20-year provider histories without modifying local Parquet data."""
    config = load_config()
    tickers = getattr(args, "tickers", None) or config.all_tickers
    result = audit_history(tickers)
    for row in result.iter_rows(named=True):
        message = (
            f"[{row['ticker']}] {row['status']}: rows={row['rows']}, "
            f"history={row['history_years']:.1f}Y, first={row['first_date']}, "
            f"last={row['last_date']}, max_gap={row['max_gap_days']}d, "
            f"quote={row['quote_currency']}, statement={row['statement_currency']}"
        )
        findings = f"; findings={row['findings']}" if row["findings"] else ""
        logger.log("WARNING" if findings else "INFO", message + findings)
    if result.filter(pl.col("status") == "ERROR").height:
        raise SystemExit(1)


def _report_settings(golden: bool) -> "AppSettings":
    settings = load_config().settings
    if not golden:
        return settings
    root = settings.golden_reports_dir
    return settings.model_copy(
        update={
            "raw_reports_dir": root / "raw",
            "report_slices_dir": root / "slices",
            "curated_dir": root / "expected",
        }
    )


def _seed_golden_cohort(base_settings: "AppSettings") -> None:
    from src.core.file_manager import write_json_atomic
    from src.etl.extraction_models import EvidenceFile, SliceManifest
    from src.etl.llm_client import sha256_file
    from src.etl.pdf_slicer import report_metadata, slice_is_current

    golden_raw = base_settings.golden_reports_dir / "raw"
    golden_slices = base_settings.golden_reports_dir / "slices"
    sources = sorted(base_settings.raw_reports_dir.glob("*/*.pdf"))
    for ticker, fy in GOLDEN_COHORT:
        target = (ticker, fy, "annual_report")
        raw_pdf = next(
            (
                path
                for path in sorted((golden_raw / ticker).glob("*.pdf"))
                if report_metadata(path) == target
            ),
            None,
        )
        if raw_pdf is None:
            source = next((path for path in sources if report_metadata(path) == target), None)
            if source is None:
                continue
            raw_pdf = golden_raw / ticker / source.name
            raw_pdf.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, raw_pdf)

        base = base_settings.report_slices_dir / ticker / f"{fy}_annual_report"
        artifacts = tuple(
            base.with_suffix(suffix) for suffix in (".pdf", ".slice.json", ".evidence.json")
        )
        if not all(path.exists() for path in artifacts):
            continue
        try:
            if not slice_is_current(base, sha256_file(raw_pdf)):
                continue
            manifest = SliceManifest.model_validate_json(artifacts[1].read_text(encoding="utf-8"))
            if (manifest.ticker, manifest.fy, manifest.kind) != target:
                continue
            if EvidenceFile.load_linked(artifacts[2]) is None:
                continue
        except ValueError:
            continue

        output = golden_slices / ticker / f"{fy}_annual_report"
        output.parent.mkdir(parents=True, exist_ok=True)
        for suffix in (".pdf", ".slice.json", ".evidence.json"):
            shutil.copy2(base.with_suffix(suffix), output.with_suffix(suffix))
        manifest = manifest.model_copy(update={"source_pdf": str(raw_pdf.resolve())})
        write_json_atomic(output.with_suffix(".slice.json"), manifest.model_dump(mode="json"))


def cmd_slice_report(args: argparse.Namespace) -> None:
    from src.etl.pdf_slicer import SliceOptions, slice_reports

    if args.golden and args.pdf is None:
        _seed_golden_cohort(load_config().settings)
    settings = _report_settings(args.golden)
    options = SliceOptions.model_validate(vars(args))
    if not slice_reports(settings, options):
        raise SystemExit(1)


def cmd_extract_report(args: argparse.Namespace) -> None:
    from src.etl.report_extractor import ExtractOptions, extract_reports

    settings = _report_settings(args.golden)
    options = ExtractOptions.model_validate(vars(args))
    paths = extract_reports(settings, options)
    if any(path.name.endswith(".failed.json") for path in paths):
        raise SystemExit(1)


def cmd_build_curated(args: argparse.Namespace) -> None:
    from src.etl.curated_builder import build_curated

    settings = _report_settings(args.golden)
    results = build_curated(
        settings.report_slices_dir,
        settings.curated_dir,
        settings.fundamentals_dir / "annual",
        args.ticker,
        overwrite=args.overwrite,
    )
    for ticker, curated, calibration in results:
        print(f"{ticker}: {len(curated.reports)} curated reports")
        print(calibration)
    if args.ticker and not results:
        raise FileNotFoundError(f"No current evidence for {args.ticker}; run extract-report first")


def cmd_verify_curated(args: argparse.Namespace) -> None:
    if args.ticker is None and not args.golden:
        raise ValueError("ticker is required unless --golden is set")
    settings = _report_settings(args.golden)
    paths = (
        sorted(settings.curated_dir.glob("*.json"))
        if args.ticker is None
        else [settings.curated_dir / f"{normalize_ticker(args.ticker)}.json"]
    )
    for path in paths:
        promoted = promote_curated_reports(path, args.years)
        years = ", ".join(f"FY{year}" for year in promoted)
        print(f"{path}: promoted {years}" if years else f"{path}: no fiscal years to promote")


def cmd_snapshot(args: argparse.Namespace) -> None:
    """Create compressed snapshots of price and fundamental data."""
    try:
        make_snapshot(args.data_type)
    except Exception:
        sys.exit(1)


def cmd_restore(args: argparse.Namespace) -> None:
    """Restore data from snapshot file(s)."""
    logger.info("=== Restoring Data from Snapshot ===")

    # Load configuration
    config = load_config()

    # Initialize archiver
    archiver = DataArchiver(config.settings.base_dir, config.settings.archive_dir)

    # High-level mode: Restore latest snapshots for prices, fundamentals, and metadata
    if args.snapshot_file is None:
        logger.info(
            "High-level restore mode: Restoring latest prices, fundamentals, and metadata snapshots"
        )

        target_base = Path(args.target_dir) if args.target_dir else config.settings.base_dir

        # Restore prices
        price_snapshots = archiver.list_snapshots("prices")
        if not price_snapshots:
            logger.warning("No prices snapshots found, skipping prices restore")
        else:
            latest_prices = price_snapshots[0]
            target_prices = target_base / "prices"
            logger.info(f"Restoring prices from {latest_prices.name}")
            try:
                archiver.restore_snapshot(latest_prices, target_prices)
                logger.success(f"✅ Prices restored to {target_prices}")
            except Exception as e:
                logger.error(f"Failed to restore prices: {e}")
                sys.exit(1)

        # Restore fundamentals
        fund_snapshots = archiver.list_snapshots("fundamentals")
        if not fund_snapshots:
            logger.warning("No fundamentals snapshots found, skipping fundamentals restore")
        else:
            latest_fund = fund_snapshots[0]
            target_fund = target_base / "fundamentals"
            logger.info(f"Restoring fundamentals from {latest_fund.name}")
            try:
                archiver.restore_snapshot(latest_fund, target_fund)
                logger.success(f"✅ Fundamentals restored to {target_fund}")
            except Exception as e:
                logger.error(f"Failed to restore fundamentals: {e}")
                sys.exit(1)

        # Restore metadata
        metadata_snapshots = archiver.list_snapshots("metadata")
        if not metadata_snapshots:
            logger.warning("No metadata snapshots found, skipping metadata restore")
        else:
            latest_metadata = metadata_snapshots[0]
            target_metadata = target_base / "metadata"
            logger.info(f"Restoring metadata from {latest_metadata.name}")
            try:
                archiver.restore_snapshot(latest_metadata, target_metadata)
                logger.success(f"✅ Metadata restored to {target_metadata}")
            except Exception as e:
                logger.error(f"Failed to restore metadata: {e}")
                sys.exit(1)

        logger.success(f"✅ All snapshots restored to {target_base}")
        return

    # Low-level mode: Restore specific snapshot file
    snapshot_path = Path(args.snapshot_file)

    if args.target_dir:
        target_dir = Path(args.target_dir)
    else:
        # Auto-detect from snapshot name
        if "prices" in snapshot_path.name:
            target_dir = config.settings.prices_dir
        elif "fundamentals" in snapshot_path.name:
            target_dir = config.settings.fundamentals_dir
        elif "metadata" in snapshot_path.name:
            target_dir = config.settings.metadata_dir
        else:
            logger.error("Cannot auto-detect target directory. Use --target-dir")
            sys.exit(1)

    try:
        archiver.restore_snapshot(snapshot_path, target_dir)
        logger.success(f"✅ Restored snapshot to {target_dir}")
    except Exception as e:
        logger.error(f"Failed to restore snapshot: {e}")
        sys.exit(1)


def cmd_list_snapshots(args: argparse.Namespace) -> None:
    """List available snapshots."""
    config = load_config()
    archiver = DataArchiver(config.settings.base_dir, config.settings.archive_dir)

    snapshots = archiver.list_snapshots(args.data_type)

    if not snapshots:
        logger.info("No snapshots found")
        return

    logger.info(f"Found {len(snapshots)} snapshot(s):")
    for snapshot in snapshots:
        size_mb = snapshot.stat().st_size / 1024 / 1024
        logger.info(f"  • {snapshot.name} ({size_mb:.2f} MB)")


def _add_reset_ticker_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--reset-ticker",
        action="append",
        default=[],
        metavar="TICKER",
        help="Atomically replace stored fundamentals after refresh; repeat per ticker.",
    )


def main() -> None:
    """Main entry point with CLI argument parsing."""
    parser = argparse.ArgumentParser(
        description="Quality Core - Data Pipeline and Management",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    subparsers = parser.add_subparsers(dest="command", required=True, help="Available commands")

    # Metadata load command
    parser_metadata = subparsers.add_parser("meta", help="Update asset metadata from yfinance")
    parser_metadata.add_argument(
        "-f",
        "--full",
        action="store_true",
        help=(
            "Update metadata for all tickers (full load)."
            " If not set, only portfolio tickers are updated."
        ),
    )
    parser_metadata.set_defaults(func=cmd_update_metadata)

    # Fundamentals ETL command
    parser_fundamentals = subparsers.add_parser(
        "fundamentals", help="Run ETL pipeline for fundamentals only"
    )
    parser_fundamentals.set_defaults(func=cmd_etl_fundamentals)
    parser_fundamentals.add_argument(
        "-f",
        "--full",
        action="store_true",
        help=(
            "Run ETL for all tickers (full load). If not set, only portfolio tickers are loaded."
        ),
    )
    _add_reset_ticker_argument(parser_fundamentals)

    # ETL command
    parser_etl = subparsers.add_parser("etl", help="Run data extraction and storage pipeline")
    parser_etl.add_argument(
        "-f",
        "--full",
        action="store_true",
        help=(
            "Run ETL for all tickers (full load). If not set, portfolio and configured "
            "price-only tickers are loaded."
        ),
    )
    _add_reset_ticker_argument(parser_etl)
    parser_etl.set_defaults(func=cmd_etl)

    # Read-only 20-year provider history audit
    parser_audit = subparsers.add_parser("audit-history", help="Audit 20-year price/FX histories")
    parser_audit.add_argument(
        "--tickers", nargs="+", metavar="TICKER", help="Default: configured universe and portfolios"
    )
    parser_audit.set_defaults(func=cmd_audit_history)

    parser_slice = subparsers.add_parser("slice-report", help="Slice annual report statements")
    parser_slice.add_argument("--ticker")
    parser_slice.add_argument("--fy", type=int)
    parser_slice.add_argument("--pdf", type=Path)
    parser_slice.add_argument("--pages", help="1-based inclusive ranges, e.g. 59-60,66")
    parser_slice.add_argument("--profile")
    parser_slice.add_argument("--model")
    parser_slice.add_argument("--workers", type=int, default=4, metavar="N")
    parser_slice.add_argument("--overwrite", action="store_true")
    parser_slice.set_defaults(func=cmd_slice_report)

    parser_extract = subparsers.add_parser("extract-report", help="Extract slice evidence")
    parser_extract.add_argument("--ticker")
    parser_extract.add_argument("--fy", type=int)
    parser_extract.add_argument("--currency")
    parser_extract.add_argument("--profile")
    parser_extract.add_argument("--model")
    parser_extract.add_argument("--workers", type=int, default=4, metavar="N")
    parser_extract.add_argument("--force-vision", action="store_true")
    parser_extract.add_argument("--overwrite", action="store_true")
    parser_extract.set_defaults(func=cmd_extract_report)

    parser_build = subparsers.add_parser("build-curated", help="Merge evidence into curated JSON")
    parser_build.add_argument("--ticker")
    parser_build.add_argument("--overwrite", action="store_true", help="Replace verified values")
    parser_build.set_defaults(func=cmd_build_curated)

    parser_verify = subparsers.add_parser("verify-curated", help="Promote reviewed fiscal years")
    parser_verify.add_argument("ticker", nargs="?")
    parser_verify.add_argument("--years", type=int, nargs="+", help="Default: all unverified years")
    parser_verify.set_defaults(func=cmd_verify_curated)

    for report_parser in (parser_slice, parser_extract, parser_build, parser_verify):
        report_parser.add_argument(
            "--golden", action="store_true", help="Use the golden report bundle"
        )

    # Snapshot command
    parser_snapshot = subparsers.add_parser("snapshot", help="Create compressed data snapshots")
    parser_snapshot.add_argument(
        "--data-type",
        nargs="+",
        choices=["prices", "fundamentals", "metadata"],
        help="Data type(s) to snapshot (default: all)",
    )
    parser_snapshot.set_defaults(func=cmd_snapshot)

    # Restore command
    parser_restore = subparsers.add_parser(
        "restore",
        help="Restore data from snapshot(s)",
        description=(
            "High-level mode (default): Restores latest prices, fundamentals, "
            "and metadata snapshots\n"
            "Low-level mode: Restores a specific snapshot file (use --snapshot-file)"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser_restore.add_argument(
        "--snapshot-file",
        type=str,
        help="Path to specific snapshot file for low-level restore",
    )
    parser_restore.add_argument(
        "--target-dir",
        type=str,
        help=(
            "Target base directory. In high-level mode, creates prices/, "
            "fundamentals/, and metadata/ subdirs. In low-level mode, specifies "
            "exact target dir."
        ),
    )
    parser_restore.set_defaults(func=cmd_restore)

    # List snapshots command
    parser_list = subparsers.add_parser("list", help="List available snapshots")
    parser_list.add_argument(
        "--data-type",
        choices=["prices", "fundamentals", "metadata"],
        help="Filter by data type",
    )
    parser_list.set_defaults(func=cmd_list_snapshots)

    # Parse arguments and execute
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
