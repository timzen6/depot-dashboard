"""Quality Core - Main Entry Point with CLI Commands.

Supports:
- etl: Run data extraction and storage pipeline
- audit-history: Audit 20-year yfinance price and FX histories without writing data
- snapshot: Create compressed backup snapshots
- restore: Restore data from snapshots
"""

import argparse
import sys
from pathlib import Path

import polars as pl
from loguru import logger

from src.config.settings import load_config
from src.data_mgmt.archiver import DataArchiver
from src.etl.history_audit import HistoryAuditor
from src.etl.orchestration import ETLOrchestrator
from src.etl.snapshot import make_snapshot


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
    result = HistoryAuditor().audit(tickers)
    for row in result.iter_rows(named=True):
        message = (
            f"[{row['ticker']}] {row['status']}: rows={row['rows']}, "
            f"history={row['history_years']:.1f}Y, first={row['first_date']}, "
            f"last={row['last_date']}, max_gap={row['max_gap_days']}d, "
            f"quote={row['quote_currency']}, statement={row['statement_currency']}"
        )
        if row["findings"]:
            logger.warning(f"{message}; findings={row['findings']}")
        else:
            logger.info(message)
    if result.filter(pl.col("status") == "ERROR").height:
        raise SystemExit(1)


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
    parser_fundamentals.add_argument(
        "--reset-ticker",
        action="append",
        default=[],
        metavar="TICKER",
        help=(
            "Atomically replace this ticker's stored periods after a successful refresh; "
            "repeat for multiple tickers. By default, unreturned periods are preserved."
        ),
    )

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
    parser_etl.add_argument(
        "--reset-ticker",
        action="append",
        default=[],
        metavar="TICKER",
        help=(
            "Atomically replace this ticker's stored fundamentals after a successful refresh; "
            "repeat for multiple tickers."
        ),
    )
    parser_etl.set_defaults(func=cmd_etl)

    # Read-only 20-year provider history audit
    parser_audit = subparsers.add_parser(
        "audit-history",
        help="Audit 20-year yfinance price depth, spikes, splits, FX gaps, and currencies",
    )
    parser_audit.add_argument(
        "--tickers",
        nargs="+",
        metavar="TICKER",
        help="Tickers to audit (default: the configured universe and portfolios)",
    )
    parser_audit.set_defaults(func=cmd_audit_history)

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
