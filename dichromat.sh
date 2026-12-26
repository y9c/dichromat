#!/bin/bash

printf '%s\n' 'LITMUS | RNA modification analysis from conversion sequencing'

# Get project directory
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Load Apptainer module (required for cluster environment)
if [ -f /data/share/apps/modules/init/profile.sh ]; then
    source /data/share/apps/modules/init/profile.sh
    module load apptainer/1.4.5 || true
fi

# Check for batch and config arguments
BATCH=""
CONFIG_FILE="${PROJECT_DIR}/config.yaml"
EXTRA_ARGS=()

for ((i=1; i<=$#; i++)); do
    arg="${!i}"
    if [ "$arg" = "--batch" ]; then
        next=$((i+1))
        BATCH="${!next}"
        i=$((i+1))
    elif [[ "$arg" == --batch=* ]]; then
        BATCH="${arg#--batch=}"
    elif [ "$arg" = "--config" ] || [ "$arg" = "-c" ]; then
        next=$((i+1))
        CONFIG_FILE="${!next}"
        # If relative path, resolve to absolute relative to CWD
        if [[ ! "$CONFIG_FILE" =~ ^/ ]]; then
            CONFIG_FILE="$(pwd)/$CONFIG_FILE"
        fi
        i=$((i+1))
    elif [[ "$arg" == --config=* ]]; then
        CONFIG_FILE="${arg#--config=}"
        if [[ ! "$CONFIG_FILE" =~ ^/ ]]; then
            CONFIG_FILE="$(pwd)/$CONFIG_FILE"
        fi
    else
        EXTRA_ARGS+=("$arg")
    fi
done

# Validate batch name
if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    echo "Usage: ./litmus --batch NAME [--config FILE] [Snakemake options]"
    exit 0
fi
if [ -z "$BATCH" ]; then
    echo "Error: --batch is required"
    echo "Usage: ./litmus --batch <batch_name> [--config <config_file>] [snakemake_args...]"
    echo ""
    echo "Examples:"
    echo "  ./litmus --batch mytest"
    echo "  ./litmus --batch mytest --config myconfig.yaml"
    exit 1
fi

# Check if config file exists
if [ ! -f "$CONFIG_FILE" ]; then
    echo "Error: Config file not found: $CONFIG_FILE"
    exit 1
fi

# Create workspace directory
WORKSPACE_DIR="${PROJECT_DIR}/workspace_${BATCH}"
mkdir -p "${WORKSPACE_DIR}"

# Set up log file
export LC_ALL=C.UTF-8
LOGFILE="${WORKSPACE_DIR}/dichromat_LOG_$(date +"%F-%H%M%S").txt"

# Snakemake binary detection
if [ -d "${PROJECT_DIR}/development/.venv" ]; then
    SNAKEMAKE_BIN="${PROJECT_DIR}/development/.venv/bin/snakemake"
else
    SNAKEMAKE_BIN="snakemake"
fi

# --- Trap Setup ---
# This ensures that if the script is interrupted (Ctrl-C), 
# it properly cleans up Snakemake locks.
cleanup_locks() {
    echo -e "\n\033[1;33m⚠️  Interrupt received. Cleaning up Snakemake locks...\033[0m"
    "$SNAKEMAKE_BIN" \
        --configfile "$CONFIG_FILE" \
        -s "${PROJECT_DIR}/Snakefile" \
        --directory "${WORKSPACE_DIR}" \
        --config batch="$BATCH" project_dir="${PROJECT_DIR}" \
        --unlock >> "${LOGFILE}" 2>&1
    echo -e "\033[0;32m✓ Locks cleaned. Exiting.\033[0m"
    exit 1
}

trap cleanup_locks SIGINT SIGTERM

echo -e "\033[0;32mLog file:\033[0m ${LOGFILE}"
echo -e "\033[0;32mConfig file:\033[0m ${CONFIG_FILE}"
echo "Starting pipeline..."

# Run snakemake
echo "Running pipeline... (output logged to: ${LOGFILE})"

"$SNAKEMAKE_BIN" \
    --configfile "$CONFIG_FILE" \
    -p --rerun-incomplete \
    -s "${PROJECT_DIR}/Snakefile" \
    --directory "${WORKSPACE_DIR}" \
    --config batch="$BATCH" project_dir="${PROJECT_DIR}" \
    -j 100 \
    --use-singularity \
    --singularity-args "-B /data -B ${PROJECT_DIR}/src:/pipeline/src --pwd ${WORKSPACE_DIR}" \
    "${EXTRA_ARGS[@]}" >> "${LOGFILE}" 2>&1

EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    echo -e "\033[0;32m✓ Pipeline completed successfully\033[0m"
else
    echo -e "\033[0;31m✗ Pipeline failed with exit code $EXIT_CODE\033[0m"
    # Auto-unlock on failure to prevent manual intervention
    echo -e "\033[1;33mAttempting automatic unlock...\033[0m"
    "$SNAKEMAKE_BIN" \
        --configfile "$CONFIG_FILE" \
        -s "${PROJECT_DIR}/Snakefile" \
        --directory "${WORKSPACE_DIR}" \
        --config batch="$BATCH" \
        --unlock >> "${LOGFILE}" 2>&1
    echo -e "\033[0;32m✓ Unlock command finished.\033[0m"
fi

exit $EXIT_CODE
