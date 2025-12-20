"""
Notification Module

Handles email notifications for pipeline events.
"""

import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)


class NotificationError(Exception):
    """Exception raised for notification errors."""
    pass


class EmailNotifier:
    """Sends email notifications for pipeline events."""

    def __init__(
        self,
        recipient: str,
        smtp_server: str = "smtp.gmail.com",
        smtp_port: int = 587,
        smtp_user: Optional[str] = None,
        smtp_password: Optional[str] = None,
        sender: Optional[str] = None,
        enabled: bool = True
    ):
        """
        Initialize email notifier.

        Args:
            recipient: Email address to send notifications to
            smtp_server: SMTP server hostname
            smtp_port: SMTP server port
            smtp_user: SMTP username (often same as sender email)
            smtp_password: SMTP password or app password
            sender: Sender email address (defaults to smtp_user)
            enabled: Whether notifications are enabled
        """
        self.recipient = recipient
        self.smtp_server = smtp_server
        self.smtp_port = smtp_port
        self.smtp_user = smtp_user
        self.smtp_password = smtp_password
        self.sender = sender or smtp_user
        self.enabled = enabled

    def _send_email(self, subject: str, body: str) -> bool:
        """
        Send an email.

        Args:
            subject: Email subject
            body: Email body (plain text)

        Returns:
            True if sent successfully
        """
        if not self.enabled:
            logger.debug("Notifications disabled, skipping email")
            return True

        if not self.smtp_user or not self.smtp_password:
            logger.warning("SMTP credentials not configured, skipping email")
            return False

        try:
            msg = MIMEMultipart()
            msg['From'] = self.sender
            msg['To'] = self.recipient
            msg['Subject'] = subject

            msg.attach(MIMEText(body, 'plain'))

            with smtplib.SMTP(self.smtp_server, self.smtp_port) as server:
                server.starttls()
                server.login(self.smtp_user, self.smtp_password)
                server.send_message(msg)

            logger.info(f"Email sent: {subject}")
            return True

        except Exception as e:
            logger.error(f"Failed to send email: {e}")
            return False

    def notify_pipeline_started(
        self,
        total_files: int,
        total_batches: int,
        total_size_gb: float
    ) -> bool:
        """
        Send notification that pipeline has started.

        Args:
            total_files: Number of files to process
            total_batches: Number of batches
            total_size_gb: Total data size in GB

        Returns:
            True if sent successfully
        """
        subject = "CryoEM Pipeline Started"
        body = f"""
CryoEM Motion Correction Pipeline Started

Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

Dataset Summary:
- Total files: {total_files}
- Total batches: {total_batches}
- Total size: {total_size_gb:.2f} GB

You will receive updates as batches complete.
"""
        return self._send_email(subject, body)

    def notify_batch_complete(
        self,
        batch_id: int,
        total_batches: int,
        files_in_batch: int,
        batch_size_gb: float,
        total_completed: int,
        total_files: int,
        elapsed_time: Optional[str] = None
    ) -> bool:
        """
        Send notification that a batch has completed.

        Args:
            batch_id: Completed batch ID
            total_batches: Total number of batches
            files_in_batch: Number of files in the batch
            batch_size_gb: Size of the batch in GB
            total_completed: Total files completed so far
            total_files: Total files in dataset
            elapsed_time: Optional elapsed time string

        Returns:
            True if sent successfully
        """
        progress_pct = (total_completed / total_files * 100) if total_files > 0 else 0

        subject = f"CryoEM Pipeline - Batch {batch_id + 1}/{total_batches} Complete"
        body = f"""
CryoEM Motion Correction Pipeline - Batch Complete

Batch {batch_id + 1} of {total_batches} completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

Batch Details:
- Files processed: {files_in_batch}
- Batch size: {batch_size_gb:.2f} GB

Overall Progress:
- Files completed: {total_completed}/{total_files} ({progress_pct:.1f}%)
- Batches completed: {batch_id + 1}/{total_batches}
"""
        if elapsed_time:
            body += f"- Elapsed time: {elapsed_time}\n"

        remaining = total_batches - batch_id - 1
        if remaining > 0:
            body += f"\n{remaining} batch(es) remaining."
        else:
            body += "\nThis was the final batch. Pipeline finishing..."

        return self._send_email(subject, body)

    def notify_error(
        self,
        error_message: str,
        batch_id: Optional[int] = None,
        stage: Optional[str] = None,
        context: Optional[dict] = None
    ) -> bool:
        """
        Send error notification.

        Args:
            error_message: Description of the error
            batch_id: Batch where error occurred (if applicable)
            stage: Stage of pipeline (transfer, processing, etc.)
            context: Additional context info

        Returns:
            True if sent successfully
        """
        subject = "CryoEM Pipeline ERROR - Action Required"

        body = f"""
CryoEM Motion Correction Pipeline - ERROR

An error occurred at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

Error: {error_message}
"""
        if batch_id is not None:
            body += f"Batch: {batch_id}\n"
        if stage:
            body += f"Stage: {stage}\n"
        if context:
            body += "\nAdditional Context:\n"
            for key, value in context.items():
                body += f"  {key}: {value}\n"

        body += """
The pipeline has stopped and requires your attention.

To resume after fixing the issue:
  python pipeline.py start

To check current status:
  python pipeline.py status
"""
        return self._send_email(subject, body)

    def notify_pipeline_complete(
        self,
        total_files: int,
        total_batches: int,
        elapsed_time: str,
        failed_files: int = 0
    ) -> bool:
        """
        Send notification that pipeline has completed.

        Args:
            total_files: Total files processed
            total_batches: Total batches processed
            elapsed_time: Total elapsed time
            failed_files: Number of failed files (if any)

        Returns:
            True if sent successfully
        """
        if failed_files > 0:
            subject = "CryoEM Pipeline Complete (with errors)"
            status = f"COMPLETED WITH {failed_files} FAILED FILES"
        else:
            subject = "CryoEM Pipeline Complete - SUCCESS"
            status = "SUCCESS"

        body = f"""
CryoEM Motion Correction Pipeline - Complete

Status: {status}
Completed at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

Summary:
- Total files processed: {total_files}
- Successful: {total_files - failed_files}
- Failed: {failed_files}
- Total batches: {total_batches}
- Total time: {elapsed_time}

Motion-corrected files have been transferred back to your local drive.
"""
        if failed_files > 0:
            body += """
To see which files failed, run:
  python pipeline.py status --verbose
"""
        return self._send_email(subject, body)

    def test_connection(self) -> bool:
        """
        Test SMTP connection.

        Returns:
            True if connection successful
        """
        if not self.enabled:
            logger.info("Notifications disabled")
            return True

        if not self.smtp_user or not self.smtp_password:
            logger.warning("SMTP credentials not configured")
            return False

        try:
            with smtplib.SMTP(self.smtp_server, self.smtp_port) as server:
                server.starttls()
                server.login(self.smtp_user, self.smtp_password)
            logger.info("SMTP connection successful")
            return True
        except Exception as e:
            logger.error(f"SMTP connection failed: {e}")
            return False


def format_elapsed_time(seconds: float) -> str:
    """
    Format elapsed seconds as human-readable string.

    Args:
        seconds: Number of seconds

    Returns:
        Formatted string like "2h 15m 30s"
    """
    hours, remainder = divmod(int(seconds), 3600)
    minutes, secs = divmod(remainder, 60)

    parts = []
    if hours > 0:
        parts.append(f"{hours}h")
    if minutes > 0:
        parts.append(f"{minutes}m")
    if secs > 0 or not parts:
        parts.append(f"{secs}s")

    return " ".join(parts)
