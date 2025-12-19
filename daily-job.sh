#!/bin/bash

# Daily job script
# This script runs the Python extraction and restarts containers

PROJECT_DIR="/home/genie/eBay/ingestion-pipeline"
cd "$PROJECT_DIR" || exit 1

# Create daily_logs directory if it doesn't exist
mkdir -p daily_logs

# Generate log filename with today's date - Absolute path used to prevent 'cd' breakages
LOG_FILE="$PROJECT_DIR/daily_logs/$(date +%Y-%m-%d)-extract-tag.log"

# Helper for lnav-compatible logging
log_it() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') $1" | tee -a "$LOG_FILE"
}

# Record start time
START_TIME=$(date +%s)

log_it "Starting daily job"

# Activate virtual environment
log_it "Activating virtual environment..."
source .venv/bin/activate

# Load environment variables
log_it "Loading environment variables..."
set -a
source .env
source cloud-credentials
set +a

# Restart Prefect containers using docker-compose
log_it "Restarting prefect containers..."
cd "$PROJECT_DIR/prefect" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    log_it "prefect containers restarted successfully"
else
    log_it "ERROR: Failed to restart prefect containers"
    exit 1
fi

# Restart monitor containers using docker-compose
log_it "Restarting monitor containers..."
cd "$PROJECT_DIR/monitor" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    log_it "monitor containers restarted successfully"
else
    log_it "ERROR: Failed to restart monitor containers"
    exit 1
fi

# Restart Docker containers using docker-compose
log_it "Restarting classification-agent containers..."
cd "$PROJECT_DIR/classification-agent" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    log_it "Classification-agent containers restarted successfully"
else
    log_it "ERROR: Failed to restart classification-agent containers"
    exit 1
fi

log_it "Restarting haproxy containers..."
cd "$PROJECT_DIR/haproxy" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    log_it "Haproxy containers restarted successfully"
else
    log_it "ERROR: Failed to restart haproxy containers"
    exit 1
fi

# Run the Python script
cd "$PROJECT_DIR"
log_it "Running Python extraction..."
python3 src/main.py --since 2d --query-definition query_list_all.json --output /var/lib/pulse/daily_runs >> "$LOG_FILE" 2>&1

# Check if Python script succeeded
if [ $? -eq 0 ]; then
    log_it "Python script completed successfully"
else
    log_it "ERROR: Python script failed with exit code $?"
fi

# Calculate duration
END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))
HOURS=$((DURATION / 3600))
MINUTES=$(((DURATION % 3600) / 60))
SECONDS=$((DURATION % 60))

log_it "Daily job completed in ${HOURS}h ${MINUTES}m ${SECONDS}s"