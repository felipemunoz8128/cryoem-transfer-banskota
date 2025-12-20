# CryoEM Motion Correction Pipeline

Automated pipeline for transferring cryo-EM MRC movies to a computing cluster, running MotionCor3 motion correction, and transferring results back.

## Features

- **Batch processing**: Automatically batches files by grid (up to 450GB per batch)
- **Globus transfers**: Reliable large file transfers between local storage and cluster
- **SGE job submission**: Submits MotionCor3 jobs to the cluster via SSH
- **Email notifications**: Get updates on batch completion and errors
- **Crash recovery**: Saves state and can resume interrupted runs
- **Organized output**:
  - `motioncor3_output/{grid}/` - All MotionCor3 output files
  - `motion_corrected/{grid}/` - Only dose-weighted micrographs (*_DW.mrc)

## Prerequisites

- Python 3.10+
- [Globus CLI](https://docs.globus.org/cli/) installed and authenticated
- SSH key authentication to the cluster
- Globus Connect Personal running on the machine with the data

## Installation

```bash
git clone https://github.com/felipemunoz8128/transfer-micrographs.git
cd transfer-micrographs

# Create virtual environment
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Set up configuration
cp config.yaml.template config.yaml
# Edit config.yaml with your settings
```

## Configuration

Edit `config.yaml` with:

- **Globus endpoints**: Source (local) and destination (cluster) endpoint IDs
- **Paths**: Dataset directory and cluster working directories
- **SSH**: Cluster hostname and username
- **MotionCor3**: Executable path and parameters (pixsize, fmdose, etc.)
- **Email**: Gmail address and app password for notifications

## Usage

```bash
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
4. **Notify**: Send email on completion or error

## Cluster Configuration

The SGE job script (`lib/motioncor_job.sh`) is configured for BU SCC with:
- 1 GPU (compute capability 7.0+, 80GB memory)
- 8 CPU cores
- CUDA 12.8

Modify the script for different cluster configurations.
