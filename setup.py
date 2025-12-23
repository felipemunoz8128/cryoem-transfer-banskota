#!/usr/bin/env python3
"""
CryoEM Pipeline Setup Script

Interactive configuration wizard that generates config.yaml from config.yaml.template.
Guides users through required settings with validation and helpful prompts.

Usage:
    python setup.py           # Interactive setup - creates config.yaml
    python setup.py --test    # Test connections (SSH, Globus, SMTP)
"""

import argparse
import os
import re
import shutil
import smtplib
import subprocess
import sys
from pathlib import Path


def print_header(text):
    """Print a formatted header."""
    print(f"\n{'='*60}")
    print(f"  {text}")
    print(f"{'='*60}\n")


def print_step(num, text):
    """Print a step indicator."""
    print(f"\n[{num}] {text}")
    print("-" * 40)


def validate_username(username):
    """Validate SCC username format (alphanumeric + underscore)."""
    if not username:
        return False, "Username cannot be empty"
    if not re.match(r'^[a-zA-Z][a-zA-Z0-9_]*$', username):
        return False, "Username must start with a letter and contain only letters, numbers, and underscores"
    if len(username) > 32:
        return False, "Username too long (max 32 characters)"
    return True, ""


def validate_email(email, domain=None):
    """Validate email format, optionally checking domain."""
    if not email:
        return False, "Email cannot be empty"
    if not re.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', email):
        return False, "Invalid email format"
    if domain and not email.lower().endswith(domain):
        return False, f"Email must end with {domain}"
    return True, ""


def validate_path(path):
    """Validate that path starts with /."""
    if not path:
        return False, "Path cannot be empty"
    if not path.startswith('/'):
        return False, "Path must be absolute (start with /)"
    return True, ""


def prompt_with_validation(prompt_text, validator, default=None, allow_empty=False):
    """Prompt user for input with validation and optional default."""
    while True:
        if default:
            user_input = input(f"{prompt_text} [{default}]: ").strip()
            if not user_input:
                user_input = default
        else:
            user_input = input(f"{prompt_text}: ").strip()

        if not user_input and allow_empty:
            return user_input

        if validator:
            valid, error = validator(user_input)
            if not valid:
                print(f"  ❌ {error}")
                continue

        return user_input


def prompt_yes_no(prompt_text, default=True):
    """Prompt for yes/no with default."""
    default_str = "Y/n" if default else "y/N"
    while True:
        response = input(f"{prompt_text} [{default_str}]: ").strip().lower()
        if not response:
            return default
        if response in ('y', 'yes'):
            return True
        if response in ('n', 'no'):
            return False
        print("  Please enter 'y' or 'n'")


def check_existing_config():
    """Check if config.yaml exists and prompt for overwrite."""
    config_path = Path("config.yaml")
    if config_path.exists():
        print("\n⚠️  config.yaml already exists!")
        if not prompt_yes_no("Overwrite existing configuration?", default=False):
            print("Setup cancelled. Existing config.yaml preserved.")
            sys.exit(0)
        # Backup existing config
        backup_path = Path("config.yaml.backup")
        shutil.copy(config_path, backup_path)
        print(f"  Backed up existing config to {backup_path}")


def load_template():
    """Load config.yaml.template."""
    template_path = Path("config.yaml.template")
    if not template_path.exists():
        print("❌ Error: config.yaml.template not found")
        print("Make sure you're running this from the pipeline directory.")
        sys.exit(1)
    return template_path.read_text()


def interactive_setup():
    """Run interactive setup to create config.yaml."""
    print_header("CryoEM Pipeline Configuration Setup")

    print("This wizard will help you configure the pipeline.")
    print("You'll need:")
    print("  • Your BU SCC username")
    print("  • Your lab's project name on SCC")
    print("  • SSH key access to scc1.bu.edu")
    print("  • Globus CLI authenticated")

    check_existing_config()

    # Load template
    config = load_template()

    # Step 1: SCC Username
    print_step(1, "BU SCC Account")
    print("Enter your SCC username (the one you use to SSH to scc1.bu.edu)")
    username = prompt_with_validation(
        "SCC username",
        validate_username
    )

    # Step 2: Project name
    print_step(2, "Lab Project")
    print("Enter your lab's project name on SCC.")
    print("This is used for paths like /projectnb/<project>/...")
    project = prompt_with_validation(
        "Project name",
        lambda x: (bool(x), "Project name cannot be empty"),
        default="banskotalab"
    )

    # Step 3: MotionCor3 path
    print_step(3, "MotionCor3 Location")
    default_mc3_path = f"/projectnb/{project}/{username}/MotionCor3/MotionCor3"
    print(f"Enter the full path to MotionCor3 on the cluster.")
    print(f"If you've installed it in your home area, the default should work.")
    mc3_path = prompt_with_validation(
        "MotionCor3 path",
        validate_path,
        default=default_mc3_path
    )

    # Step 4: Email Notifications (optional)
    print_step(4, "Email Notifications (Optional)")
    print("The pipeline can send email notifications when batches complete or errors occur.")
    print("This requires a Gmail account with an App Password.")
    print()
    enable_notifications = prompt_yes_no("Enable email notifications?", default=False)

    bu_email = None
    gmail = None
    app_password = None

    if enable_notifications:
        print()
        print("Where should notifications be sent?")
        bu_email = prompt_with_validation(
            "Your email",
            lambda x: validate_email(x)
        )

        print()
        print("Enter the Gmail address that will SEND emails.")
        gmail = prompt_with_validation(
            "Gmail address",
            lambda x: validate_email(x, "@gmail.com")
        )

        print()
        print("You need a Gmail App Password (NOT your regular password).")
        print("To create one:")
        print("  1. Go to https://myaccount.google.com/apppasswords")
        print("  2. Select 'Mail' as the app")
        print("  3. Copy the 16-character password")
        print()
        app_password = prompt_with_validation(
            "App password (16 chars, no spaces)",
            lambda x: (len(x.replace(" ", "")) == 16, "App password should be 16 characters")
        )
        # Remove any spaces
        app_password = app_password.replace(" ", "")

    # Build cluster paths
    cluster_input = f"/projectnb/{project}/{username}/motioncor/input"
    cluster_output = f"/projectnb/{project}/{username}/motioncor/output"

    # Replace placeholders in config
    config = config.replace('YOUR_PROJECT', project)
    config = config.replace('YOUR_USERNAME', username)
    config = config.replace('YOUR_SCC_USERNAME', username)

    # Handle notifications
    if enable_notifications:
        config = config.replace('YOUR_EMAIL@bu.edu', bu_email)
        config = config.replace('YOUR_GMAIL@gmail.com', gmail)
        config = config.replace('YOUR_APP_PASSWORD_HERE', app_password)
    else:
        # Disable notifications and leave placeholders (they won't be used)
        config = config.replace('enabled: true', 'enabled: false')

    # Handle MotionCor3 path (need to replace the full default path)
    default_mc3 = f"/projectnb/{project}/{username}/MotionCor3/MotionCor3"
    if mc3_path != default_mc3:
        config = config.replace(default_mc3, mc3_path)

    # Write config
    config_path = Path("config.yaml")
    config_path.write_text(config)

    print_header("Configuration Complete!")
    print(f"✅ Created: {config_path}")
    print()
    print("Configured values:")
    print(f"  • SCC username: {username}")
    print(f"  • Project: {project}")
    print(f"  • Cluster input: {cluster_input}")
    print(f"  • Cluster output: {cluster_output}")
    print(f"  • MotionCor3: {mc3_path}")
    if enable_notifications:
        print(f"  • Notifications: enabled (to {bu_email})")
    else:
        print(f"  • Notifications: disabled")
    print()
    print("Next steps:")
    print("  1. Ensure your SSH key is set up for scc1.bu.edu")
    print("  2. Authenticate Globus CLI: globus login")
    print("  3. Test connections: python setup.py --test")
    print("  4. Run the pipeline: python pipeline.py start")
    print()

    # Offer to test connections
    if prompt_yes_no("Would you like to test connections now?"):
        test_connections()


def test_ssh(config):
    """Test SSH connection to SCC."""
    import yaml

    user = config['ssh']['user']
    host = config['ssh']['host']

    print(f"\n  Testing SSH to {user}@{host}...")

    try:
        result = subprocess.run(
            ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
             f'{user}@{host}', 'echo', 'SSH OK'],
            capture_output=True,
            text=True,
            timeout=15
        )

        if result.returncode == 0 and 'SSH OK' in result.stdout:
            print(f"  ✅ SSH connection successful")
            return True
        else:
            print(f"  ❌ SSH connection failed")
            if 'Permission denied' in result.stderr:
                print("     Your SSH key may not be set up.")
                print("     Run: ssh-keygen -t ed25519")
                print("     Then: ssh-copy-id {user}@{host}")
            elif 'Host key verification failed' in result.stderr:
                print("     Host key verification failed.")
                print(f"     Run: ssh-keyscan {host} >> ~/.ssh/known_hosts")
            else:
                print(f"     Error: {result.stderr.strip()}")
            return False

    except subprocess.TimeoutExpired:
        print(f"  ❌ SSH connection timed out")
        print("     Check your network connection and VPN if required.")
        return False
    except FileNotFoundError:
        print(f"  ❌ SSH command not found")
        return False


def test_globus(config):
    """Test Globus endpoint accessibility."""
    source_ep = config['globus']['source_endpoint']
    dest_ep = config['globus']['dest_endpoint']

    print(f"\n  Testing Globus endpoints...")

    all_ok = True

    for name, ep_id in [('Source (local)', source_ep), ('Destination (SCC)', dest_ep)]:
        try:
            result = subprocess.run(
                ['globus', 'endpoint', 'show', ep_id],
                capture_output=True,
                text=True,
                timeout=30
            )

            if result.returncode == 0:
                print(f"  ✅ {name} endpoint accessible")
            else:
                print(f"  ❌ {name} endpoint failed: {ep_id}")
                if 'not logged in' in result.stderr.lower():
                    print("     Run: globus login")
                else:
                    print(f"     Error: {result.stderr.strip()[:100]}")
                all_ok = False

        except subprocess.TimeoutExpired:
            print(f"  ❌ {name} endpoint timed out")
            all_ok = False
        except FileNotFoundError:
            print(f"  ❌ Globus CLI not found")
            print("     Install: pip install globus-cli")
            print("     Then: globus login")
            return False

    return all_ok


def test_smtp(config):
    """Test SMTP connection (without sending email)."""
    smtp_server = config['notifications']['smtp_server']
    smtp_port = config['notifications']['smtp_port']
    smtp_user = config['notifications']['smtp_user']
    smtp_password = config['notifications']['smtp_password']

    print(f"\n  Testing SMTP connection to {smtp_server}:{smtp_port}...")

    try:
        server = smtplib.SMTP(smtp_server, smtp_port, timeout=10)
        server.starttls()
        server.login(smtp_user, smtp_password)
        server.quit()
        print(f"  ✅ SMTP connection successful")
        return True
    except smtplib.SMTPAuthenticationError:
        print(f"  ❌ SMTP authentication failed")
        print("     Check your Gmail App Password.")
        print("     Get a new one at: https://myaccount.google.com/apppasswords")
        return False
    except smtplib.SMTPException as e:
        print(f"  ❌ SMTP error: {e}")
        return False
    except Exception as e:
        print(f"  ❌ SMTP connection failed: {e}")
        return False


def test_connections():
    """Test all connections using config.yaml."""
    import yaml

    print_header("Connection Tests")

    config_path = Path("config.yaml")
    if not config_path.exists():
        print("❌ config.yaml not found")
        print("Run 'python setup.py' first to create configuration.")
        sys.exit(1)

    with open(config_path) as f:
        config = yaml.safe_load(f)

    results = []

    # Test SSH
    results.append(('SSH', test_ssh(config)))

    # Test Globus
    results.append(('Globus', test_globus(config)))

    # Test SMTP (only if notifications enabled)
    if config.get('notifications', {}).get('enabled', False):
        results.append(('SMTP', test_smtp(config)))
    else:
        print("\n  ⏭️  Skipping SMTP test (notifications disabled)")

    # Summary
    print_header("Test Results")
    all_passed = True
    for name, passed in results:
        status = "✅ PASS" if passed else "❌ FAIL"
        print(f"  {name}: {status}")
        if not passed:
            all_passed = False

    print()
    if all_passed:
        print("All tests passed! Your pipeline is ready to run.")
        print("Start with: python pipeline.py start")
    else:
        print("Some tests failed. Fix the issues above before running the pipeline.")

    return all_passed


def main():
    parser = argparse.ArgumentParser(
        description="CryoEM Pipeline Setup - Configure and test the pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    python setup.py           # Interactive setup wizard
    python setup.py --test    # Test connections (SSH, Globus, SMTP)
        """
    )

    parser.add_argument(
        '--test',
        action='store_true',
        help='Test connections using existing config.yaml'
    )

    args = parser.parse_args()

    if args.test:
        success = test_connections()
        sys.exit(0 if success else 1)
    else:
        interactive_setup()


if __name__ == '__main__':
    main()
