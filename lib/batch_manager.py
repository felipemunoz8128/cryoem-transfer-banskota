"""
Batch Manager Module

Handles file discovery, batch calculation, and state management for the pipeline.
Supports nested cryo-EM directory structures with per-grid batching.
"""

import json
import os
import logging
from pathlib import Path
from dataclasses import dataclass, asdict, field
from typing import Optional
from datetime import datetime
from enum import Enum

logger = logging.getLogger(__name__)


class FileStatus(str, Enum):
    """Status of individual files in the pipeline."""
    PENDING = "pending"
    TRANSFERRING_TO = "transferring_to_cluster"
    PROCESSING = "processing"
    TRANSFERRING_FROM = "transferring_from_cluster"
    COMPLETED = "completed"
    FAILED = "failed"


class BatchStatus(str, Enum):
    """Status of a batch in the pipeline."""
    PENDING = "pending"
    TRANSFERRING_TO = "transferring_to_cluster"
    PROCESSING = "processing"
    TRANSFERRING_FROM = "transferring_from_cluster"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass
class FileInfo:
    """Information about a single file."""
    name: str
    path: str
    size_bytes: int
    grid_name: str
    relative_path: str  # Path relative to grid folder
    status: str = FileStatus.PENDING
    batch_id: Optional[int] = None

    def size_gb(self) -> float:
        return self.size_bytes / (1024 ** 3)


@dataclass
class BatchInfo:
    """Information about a batch of files (typically one grid)."""
    batch_id: int
    grid_name: str
    files: list[str]  # List of file names
    total_size_bytes: int
    status: str = BatchStatus.PENDING
    transfer_to_task_id: Optional[str] = None
    job_id: Optional[str] = None
    transfer_from_task_id: Optional[str] = None
    started_at: Optional[str] = None
    completed_at: Optional[str] = None

    def size_gb(self) -> float:
        return self.total_size_bytes / (1024 ** 3)


@dataclass
class PipelineState:
    """Complete pipeline state for persistence."""
    dataset_dir: str
    files: dict[str, dict]  # filename -> FileInfo as dict
    batches: list[dict]  # List of BatchInfo as dict
    grids: list[str] = field(default_factory=list)  # List of grid names
    current_batch: int = 0
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    total_files: int = 0
    completed_files: int = 0


class BatchManager:
    """Manages file batching and state for the pipeline with grid-based organization."""

    def __init__(
        self,
        dataset_dir: str,
        max_batch_size_gb: float = 450,
        state_file: str = "state/pipeline_state.json"
    ):
        """
        Initialize batch manager.

        Args:
            dataset_dir: Dataset directory containing raw_data/ folder
            max_batch_size_gb: Maximum batch size in GB
            state_file: Path to state persistence file
        """
        self.dataset_dir = Path(dataset_dir)
        self.raw_data_dir = self.dataset_dir / "raw_data"
        self.max_batch_size_bytes = int(max_batch_size_gb * 1024 ** 3)
        self.state_file = Path(state_file)
        self.files: dict[str, FileInfo] = {}
        self.batches: list[BatchInfo] = []
        self.grids: list[str] = []
        self.current_batch: int = 0
        self.started_at: Optional[datetime] = None
        self.completed_at: Optional[datetime] = None

    def discover_grids(self) -> list[str]:
        """
        Discover all grid folders in raw_data/.

        Returns:
            List of grid folder names
        """
        if not self.raw_data_dir.exists():
            raise FileNotFoundError(f"raw_data directory not found: {self.raw_data_dir}")

        grids = []
        for item in self.raw_data_dir.iterdir():
            if item.is_dir() and not item.name.startswith('.'):
                # Check if it has the expected structure (Images-Disc1 or similar)
                grids.append(item.name)

        grids.sort()
        self.grids = grids
        logger.info(f"Discovered {len(grids)} grids: {', '.join(grids)}")
        return grids

    def scan_grid_files(self, grid_name: str) -> list[FileInfo]:
        """
        Scan a grid folder for MRC movie files.

        Searches: Grid/Images-Disc*/GridSquare_*/Data/*Fractions.mrc

        Args:
            grid_name: Name of the grid folder

        Returns:
            List of FileInfo objects for files in this grid
        """
        grid_path = self.raw_data_dir / grid_name
        files = []

        # Search pattern: Images-Disc*/GridSquare_*/Data/*Fractions.mrc
        # Also handle case where structure might vary slightly
        patterns = [
            "Images-Disc*/GridSquare_*/Data/*Fractions.mrc",
            "Images-Disc*/GridSquare_*/Data/*fractions.mrc",
            "**/*Fractions.mrc",  # Fallback: recursive search
        ]

        found_files = set()
        for pattern in patterns:
            for file_path in grid_path.glob(pattern):
                if file_path.is_file() and not file_path.name.startswith('.'):
                    found_files.add(file_path)

        for file_path in found_files:
            relative = file_path.relative_to(grid_path)
            info = FileInfo(
                name=file_path.name,
                path=str(file_path),
                size_bytes=file_path.stat().st_size,
                grid_name=grid_name,
                relative_path=str(relative)
            )
            files.append(info)

        files.sort(key=lambda f: f.name)
        return files

    def scan_all_files(self) -> int:
        """
        Scan all grids for MRC files.

        Returns:
            Total number of files found
        """
        self.discover_grids()
        self.files = {}

        for grid_name in self.grids:
            grid_files = self.scan_grid_files(grid_name)
            for f in grid_files:
                # Use grid_name + filename as key to handle duplicate names across grids
                key = f"{grid_name}/{f.name}"
                self.files[key] = f

            logger.info(f"Grid '{grid_name}': {len(grid_files)} files")

        total = len(self.files)
        logger.info(f"Total: {total} files across {len(self.grids)} grids")
        return total

    def calculate_batches(self) -> int:
        """
        Calculate batches based on grids and file sizes.
        Each grid becomes one batch, unless it exceeds max_batch_size_gb.

        Returns:
            Number of batches created
        """
        self.batches = []
        batch_id = 0

        for grid_name in self.grids:
            # Get all files for this grid
            grid_files = [f for f in self.files.values() if f.grid_name == grid_name]
            if not grid_files:
                continue

            # Calculate total size of grid
            total_size = sum(f.size_bytes for f in grid_files)

            # If grid fits in one batch, create single batch
            if total_size <= self.max_batch_size_bytes:
                batch = BatchInfo(
                    batch_id=batch_id,
                    grid_name=grid_name,
                    files=[f"{grid_name}/{f.name}" for f in grid_files],
                    total_size_bytes=total_size
                )
                self.batches.append(batch)

                # Update file batch assignments
                for f in grid_files:
                    key = f"{grid_name}/{f.name}"
                    self.files[key].batch_id = batch_id

                batch_id += 1

            else:
                # Grid too large, split into multiple batches
                current_batch_files = []
                current_batch_size = 0

                for f in sorted(grid_files, key=lambda x: x.name):
                    if current_batch_size + f.size_bytes > self.max_batch_size_bytes:
                        # Save current batch
                        if current_batch_files:
                            batch = BatchInfo(
                                batch_id=batch_id,
                                grid_name=grid_name,
                                files=[f"{grid_name}/{ff.name}" for ff in current_batch_files],
                                total_size_bytes=current_batch_size
                            )
                            self.batches.append(batch)

                            for ff in current_batch_files:
                                key = f"{grid_name}/{ff.name}"
                                self.files[key].batch_id = batch_id

                            batch_id += 1
                            current_batch_files = []
                            current_batch_size = 0

                    current_batch_files.append(f)
                    current_batch_size += f.size_bytes

                # Don't forget last batch
                if current_batch_files:
                    batch = BatchInfo(
                        batch_id=batch_id,
                        grid_name=grid_name,
                        files=[f"{grid_name}/{ff.name}" for ff in current_batch_files],
                        total_size_bytes=current_batch_size
                    )
                    self.batches.append(batch)

                    for ff in current_batch_files:
                        key = f"{grid_name}/{ff.name}"
                        self.files[key].batch_id = batch_id

                    batch_id += 1

        logger.info(f"Created {len(self.batches)} batches from {len(self.grids)} grids")
        for batch in self.batches:
            logger.info(
                f"  Batch {batch.batch_id} ({batch.grid_name}): "
                f"{len(batch.files)} files, {batch.size_gb():.2f} GB"
            )

        return len(self.batches)

    def get_next_batch(self) -> Optional[BatchInfo]:
        """Get the next pending batch."""
        for batch in self.batches:
            if batch.status == BatchStatus.PENDING:
                return batch
        return None

    def get_batch(self, batch_id: int) -> Optional[BatchInfo]:
        """Get a specific batch by ID."""
        for batch in self.batches:
            if batch.batch_id == batch_id:
                return batch
        return None

    def update_batch_status(
        self,
        batch_id: int,
        status: BatchStatus,
        **kwargs
    ) -> None:
        """Update batch status and optional metadata."""
        batch = self.get_batch(batch_id)
        if batch:
            batch.status = status
            for key, value in kwargs.items():
                if hasattr(batch, key):
                    setattr(batch, key, value)

            # Update file statuses
            file_status_map = {
                BatchStatus.TRANSFERRING_TO: FileStatus.TRANSFERRING_TO,
                BatchStatus.PROCESSING: FileStatus.PROCESSING,
                BatchStatus.TRANSFERRING_FROM: FileStatus.TRANSFERRING_FROM,
                BatchStatus.COMPLETED: FileStatus.COMPLETED,
                BatchStatus.FAILED: FileStatus.FAILED,
            }
            if status in file_status_map:
                for file_key in batch.files:
                    if file_key in self.files:
                        self.files[file_key].status = file_status_map[status]

            self.save_state()

    def get_batch_file_paths(self, batch_id: int) -> list[str]:
        """Get full paths for all files in a batch."""
        batch = self.get_batch(batch_id)
        if not batch:
            return []

        return [self.files[key].path for key in batch.files if key in self.files]

    def get_batch_files_info(self, batch_id: int) -> list[FileInfo]:
        """Get FileInfo objects for all files in a batch."""
        batch = self.get_batch(batch_id)
        if not batch:
            return []

        return [self.files[key] for key in batch.files if key in self.files]

    def get_output_dir_for_batch(self, batch_id: int, base_output: Path) -> Path:
        """
        Get the output directory for a batch (grid-based organization).

        Args:
            batch_id: Batch ID
            base_output: Base output directory (motion_corrected/)

        Returns:
            Path like motion_corrected/{grid_name}/
        """
        batch = self.get_batch(batch_id)
        if not batch:
            return base_output

        return base_output / batch.grid_name

    def get_progress(self) -> dict:
        """Get current pipeline progress."""
        total_files = len(self.files)
        completed_files = sum(
            1 for f in self.files.values()
            if f.status == FileStatus.COMPLETED
        )
        failed_files = sum(
            1 for f in self.files.values()
            if f.status == FileStatus.FAILED
        )

        total_batches = len(self.batches)
        completed_batches = sum(
            1 for b in self.batches
            if b.status == BatchStatus.COMPLETED
        )
        failed_batches = sum(
            1 for b in self.batches
            if b.status == BatchStatus.FAILED
        )

        # Find current batch
        current = None
        current_grid = None
        for b in self.batches:
            if b.status not in [BatchStatus.COMPLETED, BatchStatus.FAILED, BatchStatus.PENDING]:
                current = b.batch_id
                current_grid = b.grid_name
                break

        return {
            "total_files": total_files,
            "completed_files": completed_files,
            "failed_files": failed_files,
            "pending_files": total_files - completed_files - failed_files,
            "total_batches": total_batches,
            "completed_batches": completed_batches,
            "failed_batches": failed_batches,
            "pending_batches": total_batches - completed_batches - failed_batches,
            "current_batch": current,
            "current_grid": current_grid,
            "total_grids": len(self.grids),
            "percent_complete": (completed_files / total_files * 100) if total_files > 0 else 0
        }

    def is_complete(self) -> bool:
        """Check if all batches are complete."""
        return all(
            b.status in [BatchStatus.COMPLETED, BatchStatus.FAILED]
            for b in self.batches
        )

    def save_state(self) -> None:
        """Save current state to file."""
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

        state = PipelineState(
            dataset_dir=str(self.dataset_dir),
            files={name: asdict(info) for name, info in self.files.items()},
            batches=[asdict(batch) for batch in self.batches],
            grids=self.grids,
            current_batch=self.current_batch,
            started_at=self.started_at.isoformat() if self.started_at else None,
            completed_at=self.completed_at.isoformat() if self.completed_at else None,
            total_files=len(self.files),
            completed_files=sum(
                1 for f in self.files.values()
                if f.status == FileStatus.COMPLETED
            )
        )

        with open(self.state_file, 'w') as f:
            json.dump(asdict(state), f, indent=2)

        logger.debug(f"State saved to {self.state_file}")

    def load_state(self) -> bool:
        """Load state from file if it exists."""
        if not self.state_file.exists():
            return False

        try:
            with open(self.state_file, 'r') as f:
                data = json.load(f)

            self.dataset_dir = Path(data.get('dataset_dir', str(self.dataset_dir)))
            self.raw_data_dir = self.dataset_dir / "raw_data"

            # Reconstruct files
            self.files = {}
            for name, info in data.get('files', {}).items():
                self.files[name] = FileInfo(**info)

            # Reconstruct batches
            self.batches = []
            for batch_data in data.get('batches', []):
                self.batches.append(BatchInfo(**batch_data))

            self.grids = data.get('grids', [])
            self.current_batch = data.get('current_batch', 0)

            if data.get('started_at'):
                self.started_at = datetime.fromisoformat(data['started_at'])
            if data.get('completed_at'):
                self.completed_at = datetime.fromisoformat(data['completed_at'])

            logger.info(f"Loaded state from {self.state_file}")
            progress = self.get_progress()
            logger.info(
                f"  {progress['completed_batches']}/{progress['total_batches']} batches complete, "
                f"{progress['completed_files']}/{progress['total_files']} files"
            )

            return True

        except Exception as e:
            logger.error(f"Failed to load state: {e}")
            return False

    def reset_state(self) -> None:
        """Reset state file and start fresh."""
        if self.state_file.exists():
            os.remove(self.state_file)
        self.files = {}
        self.batches = []
        self.grids = []
        self.current_batch = 0
        self.started_at = None
        self.completed_at = None
        logger.info("State reset")

    def mark_started(self) -> None:
        """Mark pipeline as started."""
        self.started_at = datetime.now()
        self.save_state()

    def mark_completed(self) -> None:
        """Mark pipeline as completed."""
        self.completed_at = datetime.now()
        self.save_state()
