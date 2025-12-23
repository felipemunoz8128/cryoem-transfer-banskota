#!/bin/bash -l

# SGE Project/Account - Change this to your lab's project name if different
# Default: banskotalab (Banskota Lab at BU SCC)
# To find your project: run "qstat -f" and look at available queues
#$ -P banskotalab
#$ -j y
#$ -l gpus=1
#$ -l gpu_c=7.0
#$ -l gpu_memory=80G
#$ -pe omp 8

# MotionCor3 SGE Job Script
# Processes all MRC files in input directory serially using one GPU
# Usage: qsub -N job_name motioncor_job.sh <input_dir> <output_dir>

# Load required modules
module load cuda/12.8

# ============ Configuration ============
# These will be replaced by the pipeline

MOTIONCOR3_BIN="${MOTIONCOR3_BIN:-/path/to/MotionCor3}"
PATCH="${MOTIONCOR_PATCH:-5 5}"
KV="${MOTIONCOR_KV:-200}"
PIXSIZE="${MOTIONCOR_PIXSIZE:-2.512}"
FMDOSE="${MOTIONCOR_FMDOSE:-1.46}"
GPU="${MOTIONCOR_GPU:-0}"

# ============ Input Arguments ============
INPUT_DIR="$1"
OUTPUT_DIR="$2"

if [ -z "$INPUT_DIR" ] || [ -z "$OUTPUT_DIR" ]; then
    echo "Usage: $0 <input_dir> <output_dir>"
    exit 1
fi

# ============ Setup ============
echo "=============================================="
echo "MotionCor3 Batch Job"
echo "=============================================="
echo "Input directory:  ${INPUT_DIR}"
echo "Output directory: ${OUTPUT_DIR}"
echo "Patch:            ${PATCH}"
echo "Kv:               ${KV}"
echo "PixSize:          ${PIXSIZE}"
echo "FmDose:           ${FMDOSE}"
echo "GPU:              ${GPU}"
echo "=============================================="
echo ""

# Create output directory
mkdir -p "${OUTPUT_DIR}"

# Navigate to working directory
cd "${INPUT_DIR}"

# ============ Process Files ============
TOTAL_FILES=$(ls -1 *Fractions.mrc 2>/dev/null | wc -l)
PROCESSED=0
FAILED=0

echo "Found ${TOTAL_FILES} files to process"
echo "Starting at $(date)"
echo ""

for INPUT_FILE in "${INPUT_DIR}"/*Fractions.mrc; do
    # Skip if no files match
    [ -e "$INPUT_FILE" ] || continue

    # Get the base filename without path and extension
    BASENAME=$(basename "$INPUT_FILE" .mrc)

    # Create output filename
    OUTPUT_FILE="${OUTPUT_DIR}/${BASENAME}_MC.mrc"

    PROCESSED=$((PROCESSED + 1))
    echo "[$PROCESSED/$TOTAL_FILES] Processing: $(basename "$INPUT_FILE")"

    # Run MotionCor3
    $MOTIONCOR3_BIN \
        -InMrc "$INPUT_FILE" \
        -OutMrc "$OUTPUT_FILE" \
        -Patch $PATCH \
        -Kv $KV \
        -PixSize $PIXSIZE \
        -FmDose $FMDOSE \
        -Gpu $GPU

    EXIT_CODE=$?

    if [ $EXIT_CODE -eq 0 ] && [ -f "$OUTPUT_FILE" ]; then
        echo "  SUCCESS: $(basename "$OUTPUT_FILE")"
    else
        echo "  FAILED: Exit code ${EXIT_CODE}"
        FAILED=$((FAILED + 1))
    fi
    echo ""
done

# ============ Summary ============
echo "=============================================="
echo "Completed at $(date)"
echo "Total files:   ${TOTAL_FILES}"
echo "Processed:     ${PROCESSED}"
echo "Failed:        ${FAILED}"
echo "=============================================="

# Exit with error if any files failed
if [ $FAILED -gt 0 ]; then
    exit 1
fi

exit 0
