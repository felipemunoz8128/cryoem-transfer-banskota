"""
SGE Job Module

Handles job submission and monitoring on SGE/Open Grid Scheduler via SSH.
"""

import subprocess
import re
import time
import logging
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


class SGEError(Exception):
    """Exception raised for SGE-related errors."""
    pass


class SGEJobManager:
    """Manages SGE jobs via SSH connection to cluster."""

    def __init__(self, ssh_host: str, ssh_user: str):
        """
        Initialize SGE job manager.

        Args:
            ssh_host: Cluster hostname
            ssh_user: SSH username
        """
        self.ssh_host = ssh_host
        self.ssh_user = ssh_user
        self.ssh_target = f"{ssh_user}@{ssh_host}"

    def _run_ssh_cmd(self, command: str, check: bool = True) -> subprocess.CompletedProcess:
        """
        Run a command on the cluster via SSH.

        Args:
            command: Command to run on cluster
            check: Whether to raise on non-zero exit

        Returns:
            CompletedProcess result
        """
        ssh_cmd = ["ssh", self.ssh_target, command]
        logger.debug(f"Running SSH command: {command}")

        result = subprocess.run(
            ssh_cmd,
            capture_output=True,
            text=True
        )

        if check and result.returncode != 0:
            raise SGEError(f"SSH command failed: {result.stderr}")

        return result

    def test_connection(self) -> bool:
        """
        Test SSH connection to cluster.

        Returns:
            True if connection successful
        """
        try:
            result = self._run_ssh_cmd("echo 'Connection OK'", check=False)
            return result.returncode == 0 and "Connection OK" in result.stdout
        except Exception as e:
            logger.error(f"SSH connection test failed: {e}")
            return False

    def submit_job(
        self,
        script_path: str,
        input_dir: str,
        output_dir: str,
        job_name: str = "motioncor",
        num_files: int = 0  # For logging only
    ) -> str:
        """
        Submit an SGE job that processes all files serially.

        Args:
            script_path: Path to job script on cluster
            input_dir: Input directory on cluster
            output_dir: Output directory on cluster
            job_name: Name for the job
            num_files: Number of files (for logging only)

        Returns:
            Job ID
        """
        # Create logs directory on cluster for SGE output
        log_dir = f"{output_dir}/logs"
        self.create_directories(log_dir)

        # Build qsub command - job script contains all resource requests
        # -o directs stdout/stderr to the logs subdirectory
        qsub_cmd = f"qsub -N {job_name} -o {log_dir} {script_path} {input_dir} {output_dir}"

        result = self._run_ssh_cmd(qsub_cmd)

        # Parse job ID from output like "Your job 12345 ("motioncor") has been submitted"
        match = re.search(r'Your job(?:-array)? (\d+)', result.stdout)
        if not match:
            raise SGEError(f"Could not parse job ID from: {result.stdout}")

        job_id = match.group(1)
        logger.info(f"Submitted job {job_id} ({num_files} files to process serially)")
        return job_id

    # Keep old name as alias for compatibility
    def submit_array_job(self, script_path, input_dir, output_dir, num_files,
                         job_name="motioncor", queue=None, gpu_resource="gpu=1"):
        """Alias for submit_job (array jobs no longer used)."""
        return self.submit_job(script_path, input_dir, output_dir, job_name, num_files)

    def get_job_status(self, job_id: str) -> dict:
        """
        Get status of jobs using qstat.

        Args:
            job_id: Job ID to check

        Returns:
            Dict with job status info
        """
        result = self._run_ssh_cmd(f"qstat -j {job_id}", check=False)

        if result.returncode != 0:
            # Job not found means it completed
            if "do not exist" in result.stderr or "Following jobs do not exist" in result.stderr:
                return {"status": "COMPLETED", "running": 0, "pending": 0}
            raise SGEError(f"qstat failed: {result.stderr}")

        # Count running and pending tasks
        result_list = self._run_ssh_cmd(f"qstat | grep {job_id}", check=False)

        running = 0
        pending = 0
        for line in result_list.stdout.strip().split('\n'):
            if not line.strip():
                continue
            parts = line.split()
            if len(parts) >= 5:
                state = parts[4]
                if 'r' in state.lower():
                    running += 1
                elif 'qw' in state.lower() or 'w' in state.lower():
                    pending += 1

        return {
            "status": "RUNNING" if running > 0 else "PENDING",
            "running": running,
            "pending": pending
        }

    def is_job_complete(self, job_id: str) -> tuple[bool, dict]:
        """
        Check if a job (including array jobs) is complete.

        Args:
            job_id: Job ID to check

        Returns:
            Tuple of (is_complete, status_dict)
        """
        status = self.get_job_status(job_id)
        is_complete = status["status"] == "COMPLETED"
        return is_complete, status

    def wait_for_job(
        self,
        job_id: str,
        poll_interval: int = 60,
        timeout: Optional[int] = None
    ) -> bool:
        """
        Wait for a job to complete.

        Args:
            job_id: Job ID to wait for
            poll_interval: Seconds between status checks
            timeout: Maximum seconds to wait (None for no timeout)

        Returns:
            True when job completes

        Raises:
            SGEError: On timeout
        """
        start_time = time.time()

        while True:
            is_complete, status = self.is_job_complete(job_id)

            if is_complete:
                logger.info(f"Job {job_id} completed")
                return True

            # Check timeout
            if timeout and (time.time() - start_time) > timeout:
                raise SGEError(f"Job {job_id} timed out after {timeout}s")

            # Log progress
            logger.info(
                f"Job {job_id}: {status['running']} running, "
                f"{status['pending']} pending"
            )

            time.sleep(poll_interval)

    def delete_job(self, job_id: str) -> bool:
        """
        Delete/cancel a running job.

        Args:
            job_id: Job ID to delete

        Returns:
            True if successful
        """
        try:
            self._run_ssh_cmd(f"qdel {job_id}")
            logger.info(f"Job {job_id} deleted")
            return True
        except SGEError as e:
            logger.warning(f"Failed to delete job {job_id}: {e}")
            return False

    def create_directories(self, *dirs: str) -> None:
        """
        Create directories on the cluster.

        Args:
            *dirs: Directory paths to create
        """
        for d in dirs:
            self._run_ssh_cmd(f"mkdir -p {d}")
            logger.debug(f"Created directory: {d}")

    def delete_directory(self, path: str) -> None:
        """
        Delete a directory on the cluster.

        Args:
            path: Directory path to delete
        """
        self._run_ssh_cmd(f"rm -rf {path}")
        logger.info(f"Deleted directory: {path}")

    def list_files(self, directory: str, pattern: str = "*.mrc") -> list[str]:
        """
        List files in a directory on the cluster.

        Args:
            directory: Directory to list
            pattern: Glob pattern for files

        Returns:
            List of file names
        """
        result = self._run_ssh_cmd(f"ls {directory}/{pattern}", check=False)

        if result.returncode != 0:
            return []

        files = [Path(f).name for f in result.stdout.strip().split('\n') if f.strip()]
        return files

    def upload_file(self, local_path: str, remote_path: str) -> None:
        """
        Upload a file to the cluster via SCP.

        Args:
            local_path: Local file path
            remote_path: Remote destination path
        """
        scp_cmd = ["scp", local_path, f"{self.ssh_target}:{remote_path}"]
        result = subprocess.run(scp_cmd, capture_output=True, text=True)

        if result.returncode != 0:
            raise SGEError(f"SCP failed: {result.stderr}")

        logger.debug(f"Uploaded {local_path} to {remote_path}")

    def check_job_exit_status(self, job_id: str) -> dict:
        """
        Check exit status of completed array job tasks using qacct.

        Args:
            job_id: Job ID to check

        Returns:
            Dict with success/failure counts
        """
        result = self._run_ssh_cmd(f"qacct -j {job_id}", check=False)

        if result.returncode != 0:
            logger.warning(f"Could not get accounting info for job {job_id}")
            return {"checked": False}

        # Parse exit status from qacct output
        succeeded = 0
        failed = 0
        for line in result.stdout.split('\n'):
            if line.strip().startswith('exit_status'):
                parts = line.split()
                if len(parts) >= 2:
                    exit_code = int(parts[1])
                    if exit_code == 0:
                        succeeded += 1
                    else:
                        failed += 1

        return {
            "checked": True,
            "succeeded": succeeded,
            "failed": failed
        }
