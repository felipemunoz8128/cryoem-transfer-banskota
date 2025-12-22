#!/usr/bin/env python3
"""
Cryo-EM Motion Correction Pipeline

Automated pipeline for transferring MRC movies to a computing cluster,
running MotionCor3 motion correction, and transferring results back.

Supports nested cryo-EM directory structures with per-grid batching.

Usage:
    python pipeline.py start          # Start or resume pipeline
    python pipeline.py status         # Show current progress
    python pipeline.py reset          # Reset state and start fresh
    python pipeline.py test           # Test connections (Globus, SSH, SMTP)
"""

import argparse
import logging
import shutil
import signal
import sys
import time
import yaml
from datetime import datetime
from pathlib import Path
from typing import Optional

from lib.globus_transfer import GlobusTransfer, GlobusTransferError
from lib.sge_jobs import SGEJobManager, SGEError
from lib.batch_manager import BatchManager, BatchStatus
from lib.notifications import EmailNotifier, format_elapsed_time


# Configure logging
def setup_logging(log_file: str = "logs/pipeline.log", level: int = logging.INFO):
    """Configure logging to file and console."""
    Path(log_file).parent.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file),
            logging.StreamHandler()
        ]
    )


logger = logging.getLogger(__name__)


class PipelineConfig:
    """Configuration loaded from YAML file."""

    def __init__(self, config_path: str = "config.yaml"):
        with open(config_path, 'r') as f:
            self.config = yaml.safe_load(f)

    @property
    def globus_source(self) -> str:
        return self.config['globus']['source_endpoint']

    @property
    def globus_dest(self) -> str:
        return self.config['globus']['dest_endpoint']

    @property
    def dataset_dir(self) -> str:
        return self.config['paths']['dataset_dir']

    @property
    def local_results(self) -> str:
        """Dose-weighted micrographs go into dataset_dir/motion_corrected/"""
        return str(Path(self.dataset_dir) / "motion_corrected")

    @property
    def local_motioncor_output(self) -> str:
        """All MotionCor3 output goes into dataset_dir/motioncor3_output/"""
        return str(Path(self.dataset_dir) / "motioncor3_output")

    @property
    def cluster_input(self) -> str:
        return self.config['paths']['cluster_input']

    @property
    def cluster_output(self) -> str:
        return self.config['paths']['cluster_output']

    @property
    def ssh_host(self) -> str:
        return self.config['ssh']['host']

    @property
    def ssh_user(self) -> str:
        return self.config['ssh']['user']

    @property
    def max_batch_size_gb(self) -> float:
        return self.config['batch']['max_size_gb']

    @property
    def motioncor3_executable(self) -> str:
        return self.config['motioncor3']['executable']

    @property
    def motioncor3_params(self) -> dict:
        mc3 = self.config['motioncor3']
        return {
            'patch': mc3.get('patch', '5 5'),
            'kv': mc3.get('kv', 200),
            'pixsize': mc3.get('pixsize', 2.512),
            'fmdose': mc3.get('fmdose', 1.46),
            'gpu': mc3.get('gpu', 0)
        }

    @property
    def retry_max_attempts(self) -> int:
        return self.config['retry']['max_attempts']

    @property
    def retry_delay(self) -> int:
        return self.config['retry']['delay_seconds']

    @property
    def notifications_enabled(self) -> bool:
        return self.config['notifications']['enabled']

    @property
    def notification_email(self) -> str:
        return self.config['notifications']['email']

    @property
    def smtp_config(self) -> dict:
        notif = self.config['notifications']
        return {
            'smtp_server': notif.get('smtp_server', 'smtp.gmail.com'),
            'smtp_port': notif.get('smtp_port', 587),
            'smtp_user': notif.get('smtp_user'),
            'smtp_password': notif.get('smtp_password')
        }

    @property
    def transfer_poll_interval(self) -> int:
        return self.config.get('polling', {}).get('transfer_check', 30)

    @property
    def job_poll_interval(self) -> int:
        return self.config.get('polling', {}).get('job_check', 60)


class MotionCorrectionPipeline:
    """Main pipeline orchestrator."""

    def __init__(self, config_path: str = "config.yaml"):
        """Initialize pipeline with configuration."""
        self.config = PipelineConfig(config_path)
        self.start_time: Optional[datetime] = None
        self.interrupted = False

        # Initialize components
        self.batch_manager = BatchManager(
            dataset_dir=self.config.dataset_dir,
            max_batch_size_gb=self.config.max_batch_size_gb
        )

        self.globus = GlobusTransfer(
            source_endpoint=self.config.globus_source,
            dest_endpoint=self.config.globus_dest
        )

        self.sge = SGEJobManager(
            ssh_host=self.config.ssh_host,
            ssh_user=self.config.ssh_user
        )

        smtp_cfg = self.config.smtp_config
        self.notifier = EmailNotifier(
            recipient=self.config.notification_email,
            smtp_server=smtp_cfg['smtp_server'],
            smtp_port=smtp_cfg['smtp_port'],
            smtp_user=smtp_cfg['smtp_user'],
            smtp_password=smtp_cfg['smtp_password'],
            enabled=self.config.notifications_enabled
        )

        # Set up signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._handle_interrupt)
        signal.signal(signal.SIGTERM, self._handle_interrupt)

    def _handle_interrupt(self, signum, frame):
        """Handle interrupt signal gracefully."""
        logger.warning("Interrupt received, saving state and stopping...")
        self.interrupted = True
        self.batch_manager.save_state()
        sys.exit(0)

    def _retry_operation(self, operation, description: str, *args, **kwargs):
        """
        Retry an operation with exponential backoff.

        Args:
            operation: Function to call
            description: Description for logging
            *args, **kwargs: Arguments to pass to operation

        Returns:
            Result of operation

        Raises:
            Last exception if all retries fail
        """
        last_error = None
        for attempt in range(self.config.retry_max_attempts):
            try:
                return operation(*args, **kwargs)
            except Exception as e:
                last_error = e
                logger.warning(
                    f"{description} failed (attempt {attempt + 1}/{self.config.retry_max_attempts}): {e}"
                )
                if attempt < self.config.retry_max_attempts - 1:
                    delay = self.config.retry_delay * (2 ** attempt)  # Exponential backoff
                    logger.info(f"Retrying in {delay} seconds...")
                    time.sleep(delay)

        raise last_error

    def _upload_job_script(self) -> str:
        """
        Upload MotionCor3 job script to cluster.

        Returns:
            Path to script on cluster
        """
        local_script = Path(__file__).parent / "lib" / "motioncor_job.sh"
        remote_script = f"{self.config.cluster_input}/motioncor_job.sh"

        # Read and customize script with config values
        with open(local_script, 'r') as f:
            script_content = f.read()

        params = self.config.motioncor3_params
        replacements = {
            'MOTIONCOR3_BIN="${MOTIONCOR3_BIN:-/path/to/MotionCor3}"':
                f'MOTIONCOR3_BIN="${{MOTIONCOR3_BIN:-{self.config.motioncor3_executable}}}"',
            'PATCH="${MOTIONCOR_PATCH:-5 5}"':
                f'PATCH="${{MOTIONCOR_PATCH:-{params["patch"]}}}"',
            'KV="${MOTIONCOR_KV:-200}"':
                f'KV="${{MOTIONCOR_KV:-{params["kv"]}}}"',
            'PIXSIZE="${MOTIONCOR_PIXSIZE:-2.512}"':
                f'PIXSIZE="${{MOTIONCOR_PIXSIZE:-{params["pixsize"]}}}"',
            'FMDOSE="${MOTIONCOR_FMDOSE:-1.46}"':
                f'FMDOSE="${{MOTIONCOR_FMDOSE:-{params["fmdose"]}}}"',
            'GPU="${MOTIONCOR_GPU:-0}"':
                f'GPU="${{MOTIONCOR_GPU:-{params["gpu"]}}}"',
        }

        for old, new in replacements.items():
            script_content = script_content.replace(old, new)

        # Write customized script locally
        temp_script = Path("state") / "motioncor_job_configured.sh"
        temp_script.parent.mkdir(exist_ok=True)
        with open(temp_script, 'w') as f:
            f.write(script_content)

        # Upload to cluster
        self.sge.upload_file(str(temp_script), remote_script)
        self.sge._run_ssh_cmd(f"chmod +x {remote_script}")

        return remote_script

    def _process_batch(self, batch) -> bool:
        """
        Process a single batch through the full pipeline.

        Args:
            batch: BatchInfo object

        Returns:
            True if batch completed successfully
        """
        batch_id = batch.batch_id
        grid_name = batch.grid_name
        logger.info(f"Processing batch {batch_id} (Grid: {grid_name}): {len(batch.files)} files, {batch.size_gb():.2f} GB")

        try:
            # Step 1: Transfer files to cluster
            logger.info(f"[Batch {batch_id}] Step 1/4: Transferring to cluster...")
            self.batch_manager.update_batch_status(batch_id, BatchStatus.TRANSFERRING_TO)

            file_paths = self.batch_manager.get_batch_file_paths(batch_id)
            file_transfers = [
                (fp, f"{self.config.cluster_input}/{Path(fp).name}")
                for fp in file_paths
            ]

            transfer_task_id = self._retry_operation(
                self.globus.transfer_files,
                "Upload transfer",
                file_transfers,
                label=f"CryoEM {grid_name} Upload"
            )

            self.batch_manager.update_batch_status(
                batch_id, BatchStatus.TRANSFERRING_TO,
                transfer_to_task_id=transfer_task_id
            )

            # Wait for upload
            success = self.globus.wait_for_task(
                transfer_task_id,
                poll_interval=self.config.transfer_poll_interval
            )
            if not success:
                raise GlobusTransferError("Upload transfer failed")

            # Step 2: Submit MotionCor3 job
            logger.info(f"[Batch {batch_id}] Step 2/4: Submitting motion correction job...")
            self.batch_manager.update_batch_status(batch_id, BatchStatus.PROCESSING)

            # Ensure output directory exists
            self.sge.create_directories(self.config.cluster_output)

            # Upload job script
            job_script = self._upload_job_script()

            job_id = self._retry_operation(
                self.sge.submit_job,
                "Job submission",
                job_script,
                self.config.cluster_input,
                self.config.cluster_output,
                job_name=f"mc3_{grid_name[:8]}",
                num_files=len(batch.files)
            )

            self.batch_manager.update_batch_status(
                batch_id, BatchStatus.PROCESSING,
                job_id=job_id
            )

            # Wait for job completion
            self.sge.wait_for_job(job_id, poll_interval=self.config.job_poll_interval)

            # Check for failures
            exit_status = self.sge.check_job_exit_status(job_id)
            if exit_status.get('checked') and exit_status.get('failed', 0) > 0:
                logger.warning(f"Batch {batch_id}: {exit_status['failed']} tasks failed")

            # Step 3: Transfer results back to grid-specific folder
            logger.info(f"[Batch {batch_id}] Step 3/4: Transferring results back...")
            self.batch_manager.update_batch_status(batch_id, BatchStatus.TRANSFERRING_FROM)

            # Create grid-specific output directories
            # All MotionCor3 output goes to motioncor3_output/{grid}/
            local_mc_output = Path(self.config.local_motioncor_output) / grid_name
            local_mc_output.mkdir(parents=True, exist_ok=True)
            # Create logs subfolder for SGE job logs
            (local_mc_output / "logs").mkdir(exist_ok=True)

            download_task_id = self._retry_operation(
                self.globus.transfer_directory,
                "Download transfer",
                self.config.cluster_output,
                str(local_mc_output),
                source_endpoint=self.config.globus_dest,
                dest_endpoint=self.config.globus_source,
                label=f"CryoEM {grid_name} Download"
            )

            self.batch_manager.update_batch_status(
                batch_id, BatchStatus.TRANSFERRING_FROM,
                transfer_from_task_id=download_task_id
            )

            success = self.globus.wait_for_task(
                download_task_id,
                poll_interval=self.config.transfer_poll_interval
            )
            if not success:
                raise GlobusTransferError("Download transfer failed")

            # Copy dose-weighted micrographs (*DW.mrc) to motion_corrected/{grid}/
            logger.info(f"[Batch {batch_id}] Copying DW micrographs to motion_corrected/...")
            local_dw_output = Path(self.config.local_results) / grid_name
            local_dw_output.mkdir(parents=True, exist_ok=True)

            # Get basenames of files in this batch to only copy their DW outputs
            batch_files_info = self.batch_manager.get_batch_files_info(batch_id)
            batch_basenames = {Path(f.name).stem for f in batch_files_info}  # e.g., "FoilHole_123_Fractions"

            # Only copy DW files from this batch
            copied_count = 0
            for dw_file in local_mc_output.glob("*_DW.mrc"):
                # DW filename: FoilHole_123_Fractions_MC_DW.mrc
                # Check if any batch file basename is a prefix of this DW file
                for basename in batch_basenames:
                    if dw_file.name.startswith(basename):
                        shutil.copy2(dw_file, local_dw_output / dw_file.name)
                        copied_count += 1
                        break
            logger.info(f"  Copied {copied_count} DW micrographs")

            # Step 4: Clean up cluster
            logger.info(f"[Batch {batch_id}] Step 4/4: Cleaning up cluster...")
            self.sge.delete_directory(self.config.cluster_input)
            self.sge.delete_directory(self.config.cluster_output)
            self.sge.create_directories(self.config.cluster_input, self.config.cluster_output)

            # Mark batch complete
            self.batch_manager.update_batch_status(
                batch_id, BatchStatus.COMPLETED,
                completed_at=datetime.now().isoformat()
            )

            # Send notification
            progress = self.batch_manager.get_progress()
            elapsed = format_elapsed_time((datetime.now() - self.start_time).total_seconds())

            self.notifier.notify_batch_complete(
                batch_id=batch_id,
                total_batches=progress['total_batches'],
                files_in_batch=len(batch.files),
                batch_size_gb=batch.size_gb(),
                total_completed=progress['completed_files'],
                total_files=progress['total_files'],
                elapsed_time=elapsed
            )

            logger.info(f"Batch {batch_id} (Grid: {grid_name}) completed successfully")
            return True

        except Exception as e:
            logger.error(f"Batch {batch_id} failed: {e}")
            self.batch_manager.update_batch_status(batch_id, BatchStatus.FAILED)

            self.notifier.notify_error(
                error_message=str(e),
                batch_id=batch_id,
                stage="processing",
                context={"grid": grid_name, "files_in_batch": len(batch.files)}
            )

            return False

    def run(self) -> bool:
        """
        Run the pipeline.

        Returns:
            True if completed successfully
        """
        self.start_time = datetime.now()

        # Check if resuming or starting fresh
        if self.batch_manager.load_state():
            logger.info("Resuming from saved state...")
        else:
            logger.info("Starting fresh pipeline run...")
            logger.info(f"Dataset directory: {self.config.dataset_dir}")

            # Scan and batch files
            num_files = self.batch_manager.scan_all_files()
            if num_files == 0:
                logger.error(f"No MRC files found in {self.config.dataset_dir}/raw_data/")
                return False

            num_batches = self.batch_manager.calculate_batches()
            self.batch_manager.mark_started()

            # Calculate total size
            total_size = sum(f.size_bytes for f in self.batch_manager.files.values())
            total_size_gb = total_size / (1024 ** 3)

            logger.info(f"Found {len(self.batch_manager.grids)} grids, {num_files} files, {total_size_gb:.2f} GB total")

            # Send start notification
            self.notifier.notify_pipeline_started(
                total_files=num_files,
                total_batches=num_batches,
                total_size_gb=total_size_gb
            )

        # Process batches
        while not self.interrupted:
            batch = self.batch_manager.get_next_batch()
            if batch is None:
                break

            success = self._process_batch(batch)
            if not success:
                logger.error("Batch failed, stopping pipeline")
                return False

        if self.batch_manager.is_complete():
            self.batch_manager.mark_completed()

            progress = self.batch_manager.get_progress()
            elapsed = format_elapsed_time((datetime.now() - self.start_time).total_seconds())

            self.notifier.notify_pipeline_complete(
                total_files=progress['total_files'],
                total_batches=progress['total_batches'],
                elapsed_time=elapsed,
                failed_files=progress['failed_files']
            )

            logger.info("Pipeline completed successfully!")
            logger.info(f"Results saved to: {self.config.local_results}")
            return True

        return False

    def show_status(self, verbose: bool = False):
        """Display current pipeline status."""
        if not self.batch_manager.load_state():
            print("No pipeline state found. Run 'python pipeline.py start' to begin.")
            return

        progress = self.batch_manager.get_progress()

        print("\n" + "=" * 50)
        print("CryoEM Motion Correction Pipeline Status")
        print("=" * 50)
        print(f"\nDataset: {self.batch_manager.dataset_dir}")
        print(f"Progress: {progress['percent_complete']:.1f}% complete")
        print(f"\nGrids: {progress['total_grids']}")
        print(f"\nFiles:")
        print(f"  - Total:     {progress['total_files']}")
        print(f"  - Completed: {progress['completed_files']}")
        print(f"  - Pending:   {progress['pending_files']}")
        print(f"  - Failed:    {progress['failed_files']}")
        print(f"\nBatches:")
        print(f"  - Total:     {progress['total_batches']}")
        print(f"  - Completed: {progress['completed_batches']}")
        print(f"  - Pending:   {progress['pending_batches']}")

        if progress['current_batch'] is not None:
            batch = self.batch_manager.get_batch(progress['current_batch'])
            print(f"\nCurrent: Batch {progress['current_batch']} - Grid '{batch.grid_name}' ({batch.status})")

        if verbose:
            print("\nBatch Details:")
            for batch in self.batch_manager.batches:
                status_icon = "✓" if batch.status == BatchStatus.COMPLETED else "○"
                print(f"  {status_icon} Batch {batch.batch_id} ({batch.grid_name}): {batch.status} "
                      f"- {len(batch.files)} files, {batch.size_gb():.2f} GB")

        print()

    def reset(self):
        """Reset pipeline state."""
        self.batch_manager.reset_state()
        print("Pipeline state reset. Run 'python pipeline.py start' to begin fresh.")

    def test_connections(self) -> bool:
        """Test all connections."""
        print("\nTesting connections...\n")
        all_ok = True

        # Test Globus
        print("Globus authentication: ", end="")
        if self.globus.check_authenticated():
            print("OK")
        else:
            print("FAILED - Run 'globus login' to authenticate")
            all_ok = False

        # Test SSH
        print("SSH connection: ", end="")
        if self.sge.test_connection():
            print("OK")
        else:
            print("FAILED - Check SSH configuration")
            all_ok = False

        # Test SMTP
        print("SMTP connection: ", end="")
        if self.notifier.test_connection():
            print("OK (disabled)" if not self.config.notifications_enabled else "OK")
        else:
            if self.config.notifications_enabled:
                print("FAILED - Check SMTP configuration")
            else:
                print("OK (disabled)")

        # Test dataset directory
        dataset_path = Path(self.config.dataset_dir)
        raw_data_path = dataset_path / "raw_data"
        print(f"\nDataset directory: {dataset_path}")
        print(f"  - Exists: ", end="")
        if dataset_path.exists():
            print("OK")
            print(f"  - raw_data/ folder: ", end="")
            if raw_data_path.exists():
                # Count grids
                grids = [d for d in raw_data_path.iterdir() if d.is_dir() and not d.name.startswith('.')]
                print(f"OK ({len(grids)} grids found)")
                for grid in grids[:5]:  # Show first 5 grids
                    print(f"      - {grid.name}")
                if len(grids) > 5:
                    print(f"      - ... and {len(grids) - 5} more")
            else:
                print("FAILED - raw_data/ not found")
                all_ok = False
        else:
            print("NOT FOUND LOCALLY")
            print("  - Note: If the drive is on a remote machine (lab workstation),")
            print("    this is OK - Globus will access it via the source endpoint.")
            print("  - Make sure Globus Connect Personal is running on that machine.")

        print()
        return all_ok


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Cryo-EM Motion Correction Pipeline"
    )
    parser.add_argument(
        'command',
        choices=['start', 'status', 'reset', 'test'],
        help="Command to run"
    )
    parser.add_argument(
        '-c', '--config',
        default='config.yaml',
        help="Path to configuration file"
    )
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help="Show verbose output"
    )

    args = parser.parse_args()

    setup_logging()

    try:
        pipeline = MotionCorrectionPipeline(args.config)

        if args.command == 'start':
            success = pipeline.run()
            sys.exit(0 if success else 1)
        elif args.command == 'status':
            pipeline.show_status(verbose=args.verbose)
        elif args.command == 'reset':
            pipeline.reset()
        elif args.command == 'test':
            success = pipeline.test_connections()
            sys.exit(0 if success else 1)

    except FileNotFoundError as e:
        logger.error(f"Configuration error: {e}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Pipeline error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
