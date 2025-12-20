"""
Globus Transfer Module

Handles file transfers between local machine and cluster using Globus CLI.
"""

import subprocess
import json
import logging
import time
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


class GlobusTransferError(Exception):
    """Exception raised for Globus transfer errors."""
    pass


class GlobusTransfer:
    """Manages Globus transfers via CLI."""

    def __init__(self, source_endpoint: str, dest_endpoint: str):
        """
        Initialize Globus transfer manager.

        Args:
            source_endpoint: Source Globus endpoint ID
            dest_endpoint: Destination Globus endpoint ID
        """
        self.source_endpoint = source_endpoint
        self.dest_endpoint = dest_endpoint

    def _run_globus_cmd(self, args: list, check: bool = True) -> subprocess.CompletedProcess:
        """
        Run a Globus CLI command.

        Args:
            args: Command arguments (without 'globus' prefix)
            check: Whether to raise exception on non-zero exit

        Returns:
            CompletedProcess result
        """
        cmd = ["globus"] + args
        logger.debug(f"Running: {' '.join(cmd)}")

        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True
        )

        if check and result.returncode != 0:
            raise GlobusTransferError(f"Globus command failed: {result.stderr}")

        return result

    def check_authenticated(self) -> bool:
        """
        Check if user is authenticated with Globus.

        Returns:
            True if authenticated, False otherwise
        """
        result = self._run_globus_cmd(["whoami"], check=False)
        return result.returncode == 0

    def login(self) -> None:
        """
        Initiate Globus login flow.
        Requires user interaction.
        """
        logger.info("Initiating Globus login...")
        subprocess.run(["globus", "login"])

    def transfer_files(
        self,
        files: list[tuple[str, str]],
        source_endpoint: Optional[str] = None,
        dest_endpoint: Optional[str] = None,
        label: str = "CryoEM Pipeline Transfer"
    ) -> str:
        """
        Initiate transfer of multiple files.

        Args:
            files: List of (source_path, dest_path) tuples
            source_endpoint: Override source endpoint
            dest_endpoint: Override destination endpoint
            label: Label for the transfer task

        Returns:
            Task ID for the transfer
        """
        src = source_endpoint or self.source_endpoint
        dst = dest_endpoint or self.dest_endpoint

        # Create batch file for transfer
        batch_lines = []
        for src_path, dst_path in files:
            batch_lines.append(f"{src_path} {dst_path}")
        batch_content = "\n".join(batch_lines)

        # Use globus transfer with batch input from stdin
        # The "--batch -" tells globus to read batch input from stdin
        cmd = [
            "globus", "transfer",
            src, dst,
            "--batch", "-",
            "--label", label,
            "--format", "json"
        ]

        result = subprocess.run(
            cmd,
            input=batch_content,
            capture_output=True,
            text=True
        )

        if result.returncode != 0:
            raise GlobusTransferError(f"Transfer initiation failed: {result.stderr}")

        # Parse task ID from JSON output
        try:
            response = json.loads(result.stdout)
            task_id = response.get("task_id")
            if not task_id:
                raise GlobusTransferError("No task_id in response")
            logger.info(f"Transfer initiated with task ID: {task_id}")
            return task_id
        except json.JSONDecodeError:
            raise GlobusTransferError(f"Failed to parse response: {result.stdout}")

    def transfer_directory(
        self,
        source_dir: str,
        dest_dir: str,
        source_endpoint: Optional[str] = None,
        dest_endpoint: Optional[str] = None,
        label: str = "CryoEM Pipeline Transfer"
    ) -> str:
        """
        Transfer an entire directory recursively.

        Args:
            source_dir: Source directory path
            dest_dir: Destination directory path
            source_endpoint: Override source endpoint
            dest_endpoint: Override destination endpoint
            label: Label for the transfer task

        Returns:
            Task ID for the transfer
        """
        src = source_endpoint or self.source_endpoint
        dst = dest_endpoint or self.dest_endpoint

        cmd = [
            "transfer",
            f"{src}:{source_dir}",
            f"{dst}:{dest_dir}",
            "--recursive",
            "--label", label,
            "--format", "json"
        ]

        result = self._run_globus_cmd(cmd)

        try:
            response = json.loads(result.stdout)
            task_id = response.get("task_id")
            if not task_id:
                raise GlobusTransferError("No task_id in response")
            logger.info(f"Transfer initiated with task ID: {task_id}")
            return task_id
        except json.JSONDecodeError:
            raise GlobusTransferError(f"Failed to parse response: {result.stdout}")

    def get_task_status(self, task_id: str) -> dict:
        """
        Get status of a transfer task.

        Args:
            task_id: Globus task ID

        Returns:
            Dict with task status information
        """
        result = self._run_globus_cmd(["task", "show", task_id, "--format", "json"])

        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError:
            raise GlobusTransferError(f"Failed to parse task status: {result.stdout}")

    def is_task_complete(self, task_id: str) -> tuple[bool, str]:
        """
        Check if a transfer task is complete.

        Args:
            task_id: Globus task ID

        Returns:
            Tuple of (is_complete, status_string)
        """
        status = self.get_task_status(task_id)
        task_status = status.get("status", "UNKNOWN")

        if task_status == "SUCCEEDED":
            return True, "SUCCEEDED"
        elif task_status == "FAILED":
            return True, "FAILED"
        elif task_status == "ACTIVE":
            return False, "ACTIVE"
        else:
            return False, task_status

    def wait_for_task(
        self,
        task_id: str,
        poll_interval: int = 30,
        timeout: Optional[int] = None
    ) -> bool:
        """
        Wait for a transfer task to complete.

        Args:
            task_id: Globus task ID
            poll_interval: Seconds between status checks
            timeout: Maximum seconds to wait (None for no timeout)

        Returns:
            True if transfer succeeded, False if failed

        Raises:
            GlobusTransferError: On timeout or error
        """
        start_time = time.time()

        while True:
            is_complete, status = self.is_task_complete(task_id)

            if is_complete:
                if status == "SUCCEEDED":
                    logger.info(f"Transfer {task_id} completed successfully")
                    return True
                else:
                    logger.error(f"Transfer {task_id} failed with status: {status}")
                    return False

            # Check timeout
            if timeout and (time.time() - start_time) > timeout:
                raise GlobusTransferError(f"Transfer {task_id} timed out after {timeout}s")

            # Log progress
            task_info = self.get_task_status(task_id)
            bytes_transferred = task_info.get("bytes_transferred", 0)
            files_transferred = task_info.get("files_transferred", 0)
            logger.info(
                f"Transfer in progress: {files_transferred} files, "
                f"{bytes_transferred / (1024**3):.2f} GB transferred"
            )

            time.sleep(poll_interval)

    def cancel_task(self, task_id: str) -> bool:
        """
        Cancel a running transfer task.

        Args:
            task_id: Globus task ID

        Returns:
            True if cancellation was successful
        """
        try:
            self._run_globus_cmd(["task", "cancel", task_id])
            logger.info(f"Task {task_id} cancelled")
            return True
        except GlobusTransferError as e:
            logger.warning(f"Failed to cancel task {task_id}: {e}")
            return False


def transfer_to_cluster(
    files: list[str],
    local_base: str,
    cluster_base: str,
    source_endpoint: str,
    dest_endpoint: str,
    label: str = "Upload to cluster"
) -> str:
    """
    Convenience function to transfer files to cluster.

    Args:
        files: List of file paths relative to local_base
        local_base: Base directory on local machine
        cluster_base: Base directory on cluster
        source_endpoint: Local Globus endpoint
        dest_endpoint: Cluster Globus endpoint
        label: Transfer label

    Returns:
        Task ID
    """
    gt = GlobusTransfer(source_endpoint, dest_endpoint)

    # Build file transfer list
    transfers = []
    for f in files:
        src_path = str(Path(local_base) / f)
        dst_path = str(Path(cluster_base) / Path(f).name)
        transfers.append((src_path, dst_path))

    return gt.transfer_files(transfers, label=label)


def transfer_from_cluster(
    source_dir: str,
    dest_dir: str,
    source_endpoint: str,
    dest_endpoint: str,
    label: str = "Download from cluster"
) -> str:
    """
    Convenience function to transfer results back from cluster.

    Args:
        source_dir: Directory on cluster
        dest_dir: Directory on local machine
        source_endpoint: Cluster Globus endpoint
        dest_endpoint: Local Globus endpoint
        label: Transfer label

    Returns:
        Task ID
    """
    gt = GlobusTransfer(source_endpoint, dest_endpoint)
    return gt.transfer_directory(source_dir, dest_dir, label=label)
