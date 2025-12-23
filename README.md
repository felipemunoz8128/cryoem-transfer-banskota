# CryoEM Motion Correction Pipeline

Automated pipeline for transferring cryo-EM MRC movies to a computing cluster, running MotionCor3 motion correction, and transferring results back.

## Features

- **Batch processing**: Automatically batches files by grid (up to 450GB per batch)
- **Globus transfers**: Reliable large file transfers between local storage and cluster
- **SGE job submission**: Submits MotionCor3 jobs to the cluster via SSH
- **Email notifications**: Optional email updates on batch completion and errors
- **Crash recovery**: Saves state and can resume interrupted runs
- **Organized output**:
  - `motioncor3_output/{grid}/` - All MotionCor3 output files
  - `motion_corrected/{grid}/` - Only dose-weighted micrographs (*_DW.mrc)

## Quick Start

```bash
# 1. Clone and set up
git clone <REPOSITORY_URL>
cd <repository-folder>
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 2. Run the setup wizard
python setup.py

# 3. Test your connections
python setup.py --test

# 4. Start the pipeline
python pipeline.py start
```

## Prerequisites

Before you begin, make sure you have:

### 1. Python 3.10+

Check your version:
```bash
python3 --version
```

### 2. BU SCC Account with SSH Key Access

You need SSH key authentication set up to connect to scc1.bu.edu without a password.

**If you haven't set up SSH keys:**
```bash
# Generate a new SSH key
ssh-keygen -t ed25519

# Copy your key to the cluster (you'll enter your password once)
ssh-copy-id YOUR_USERNAME@scc1.bu.edu

# Test it works (should connect without asking for password)
ssh YOUR_USERNAME@scc1.bu.edu "echo 'SSH working!'"
```

### 3. Globus CLI Installed and Authenticated

```bash
# Install Globus CLI
pip install globus-cli

# Log in (opens browser)
globus login

# Verify it worked
globus whoami
```

### 4. Globus Connect Personal Running

- Download from: https://www.globus.org/globus-connect-personal
- Install and run on the machine where your data is stored
- Make sure it's running before starting the pipeline

### 5. MotionCor3 Installed on the Cluster

MotionCor3 should be installed in your project space on SCC, typically at:
```
/projectnb/banskotalab/YOUR_USERNAME/MotionCor3/MotionCor3
```

If you need to install it, download from: https://emcore.ucsf.edu/ucsf-software

## Installation

1. **Clone the repository:**
   ```bash
   git clone <REPOSITORY_URL>
   cd <repository-folder>
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Run the setup wizard:**
   ```bash
   python setup.py
   ```

   The wizard will ask for:
   - Your SCC username
   - Your lab's project name (default: banskotalab)
   - Path to MotionCor3 on the cluster
   - Whether you want email notifications (optional)

5. **Test your connections:**
   ```bash
   python setup.py --test
   ```

   This verifies SSH, Globus, and (if enabled) email are working.

## Configuration

The `setup.py` wizard handles configuration automatically. It creates `config.yaml` from the template with your settings.

**What the setup wizard configures:**
- Cluster paths based on your username and project
- SSH connection to scc1.bu.edu
- MotionCor3 executable location
- Email notifications (optional)

**For manual configuration or reference:**
- See `config.yaml.template` for all available options
- MotionCor3 parameters (pixsize, fmdose) should be updated per dataset in `config.yaml`

**Per-dataset settings to update:**
```yaml
# In config.yaml - update these for each dataset:
paths:
  dataset_dir: "/Volumes/SB_lab_18TB/YOUR_DATASET"  # Path to your data

motioncor3:
  pixsize: 2.512    # Pixel size in Angstroms
  fmdose: 1.46      # Frame dose in e-/A^2
```

## Usage

```bash
# Activate the virtual environment first
source venv/bin/activate

# Test all connections
python pipeline.py test

# Start or resume pipeline
python pipeline.py start

# Check progress
python pipeline.py status
python pipeline.py status -v  # verbose

# Reset state (start fresh)
python pipeline.py reset
```

## Expected Directory Structure

**Input:**
```
/path/to/dataset/
└── raw_data/
    ├── Grid1/
    │   └── Images-Disc1/
    │       └── GridSquare_*/
    │           └── Data/
    │               └── *Fractions.mrc
    └── Grid2/
        └── ...
```

**Output:**
```
/path/to/dataset/
├── raw_data/
├── motioncor3_output/
│   ├── Grid1/
│   │   ├── *_MC.mrc
│   │   ├── *_MC_DW.mrc
│   │   ├── *_MC_DWS.mrc
│   │   ├── *_MC_Ctf.mrc
│   │   └── *_MC_Ctf.txt
│   └── Grid2/
└── motion_corrected/
    ├── Grid1/
    │   └── *_MC_DW.mrc
    └── Grid2/
```

## Workflow

1. **Scan**: Discovers grids in `raw_data/` and finds all `*Fractions.mrc` files
2. **Batch**: Groups files by grid (splits if grid exceeds batch size limit)
3. **For each batch**:
   - Transfer files to cluster via Globus
   - Submit MotionCor3 job via SSH
   - Wait for job completion
   - Transfer results back via Globus
   - Copy DW micrographs to `motion_corrected/`
   - Clean up cluster storage
4. **Notify**: Send email on completion or error (if enabled)

## Cluster Configuration

The SGE job script (`lib/motioncor_job.sh`) is configured for BU SCC with:
- 1 GPU (compute capability 7.0+, 80GB memory)
- 8 CPU cores
- CUDA 12.8

Modify the script for different cluster configurations.

## Troubleshooting

### SSH Issues

**"Permission denied (publickey)"**
- Your SSH key isn't set up for the cluster
- Solution:
  ```bash
  ssh-keygen -t ed25519
  ssh-copy-id YOUR_USERNAME@scc1.bu.edu
  ```

**"Host key verification failed"**
- First time connecting to this host
- Solution:
  ```bash
  ssh-keyscan scc1.bu.edu >> ~/.ssh/known_hosts
  ```

**Connection timeout**
- You may not be on the BU network
- Solution: Connect to BU VPN if you're off-campus

### Globus Issues

**"Not logged in" or authentication errors**
- Globus CLI session expired
- Solution:
  ```bash
  globus login
  ```

**"Endpoint not found"**
- Wrong endpoint ID in config
- Solution: Find the correct endpoint:
  ```bash
  globus endpoint search "BU SCC"
  globus endpoint local-id  # For your local endpoint
  ```

**Transfers stuck or failing**
- Globus Connect Personal may not be running
- Solution: Start the Globus Connect Personal app on your local machine

### Pipeline Issues

**"config.yaml not found"**
- Setup hasn't been run
- Solution:
  ```bash
  python setup.py
  ```

**Jobs stuck in queue**
- Cluster may be busy
- Solution: Check queue status on the cluster:
  ```bash
  ssh YOUR_USERNAME@scc1.bu.edu "qstat -u YOUR_USERNAME"
  ```

**"MotionCor3 not found" or similar**
- Path in config is wrong
- Solution: Verify the path on the cluster:
  ```bash
  ssh YOUR_USERNAME@scc1.bu.edu "ls -la /projectnb/banskotalab/YOUR_USERNAME/MotionCor3/"
  ```

### Email Issues (if notifications enabled)

**"SMTP authentication failed"**
- Gmail app password is incorrect or expired
- Solution: Generate a new app password at https://myaccount.google.com/apppasswords
- Then re-run `python setup.py` to update your config
