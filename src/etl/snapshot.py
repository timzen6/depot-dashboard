"""Create atomic market-data and curated-report snapshots."""

from datetime import date
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from loguru import logger

from src.config.settings import load_config
from src.data_mgmt.archiver import DataArchiver


def make_curated_snapshot(
    curated_annual_dir: Path, report_slices_dir: Path, archive_dir: Path
) -> Path | None:
    """Archive curated JSON and sliced PDFs/evidence in one atomic ZIP."""
    sources = (
        (curated_annual_dir, Path("data/curated/annual")),
        (report_slices_dir, Path("data/report_slices")),
    )
    files = [
        (path, archive_root / path.relative_to(source))
        for source, archive_root in sources
        if source.exists()
        for path in sorted(source.rglob("*"))
        if path.is_file() and path.suffix != ".tmp"
    ]
    if not files:
        return None
    archive_dir.mkdir(parents=True, exist_ok=True)
    snapshot_path = archive_dir / f"curated_reports_snapshot_{date.today().isoformat()}.zip"
    temporary = snapshot_path.with_suffix(".zip.tmp")
    try:
        with ZipFile(temporary, "w", compression=ZIP_DEFLATED) as archive:
            for path, archive_path in files:
                archive.write(path, archive_path.as_posix())
        temporary.replace(snapshot_path)
    finally:
        temporary.unlink(missing_ok=True)
    return snapshot_path


def make_snapshot(data_type: str | None = None) -> None:
    """Create compressed snapshots of price and fundamental data."""
    logger.info("=== Creating Data Snapshots ===")
    config = load_config()
    archiver = DataArchiver(config.settings.base_dir, config.settings.archive_dir)
    if data_type:
        data_types = [data_type]
    else:
        data_types = [
            "metadata",
            "prices",
            "fundamentals/annual",
            "fundamentals/quarterly",
        ]
    for data_type in data_types:
        try:
            snapshot_path = archiver.create_snapshot(data_type)
            logger.success(f"Created {data_type} snapshot: {snapshot_path}")
        except Exception as e:
            logger.error(f"Failed to create {data_type} snapshot: {e}")
    try:
        curated_snapshot = make_curated_snapshot(
            config.settings.curated_dir,
            config.settings.report_slices_dir,
            config.settings.archive_dir,
        )
        if curated_snapshot:
            logger.success(f"Created curated reports snapshot: {curated_snapshot}")
    except Exception as e:
        logger.error(f"Failed to create curated reports snapshot: {e}")
