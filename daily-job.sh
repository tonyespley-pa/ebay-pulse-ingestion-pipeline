#!/bin/bash

# Daily job script
# This script runs the Python extraction and restarts containers

PROJECT_DIR="/home/genie/eBay/ingestion-pipeline"
cd "$PROJECT_DIR" || exit 1

# Create daily_logs directory if it doesn't exist
mkdir -p daily_logs

# Generate log filename with today's date
LOG_FILE="$PROJECT_DIR/daily_logs/$(date +%Y-%m-%d)-extract-tag.log"

# Record start time
START_TIME=$(date +%s)

echo "Starting daily job at $(date)" | tee -a "$LOG_FILE"

# Activate virtual environment
echo "Activating virtual environment..." | tee -a "$LOG_FILE"
source .venv/bin/activate

# Load environment variables
echo "Loading environment variables..." | tee -a "$LOG_FILE"
set -a
source .env
source cloud-credentials
set +a

# Restart Prefect containers using docker-compose
echo "Restarting prefect containers..." | tee -a "$LOG_FILE"
cd "$PROJECT_DIR/prefect" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    echo "prefect containers restarted successfully" | tee -a "$LOG_FILE"
else
    echo "ERROR: Failed to restart prefect containers" | tee -a "$LOG_FILE"
    exit 1
fi


# Restart monitor containers using docker-compose
echo "Restarting monitor containers..." | tee -a "$LOG_FILE"
cd "$PROJECT_DIR/monitor" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    echo "monitor containers restarted successfully" | tee -a "$LOG_FILE"
else
    echo "ERROR: Failed to restart monitor containers" | tee -a "$LOG_FILE"
    exit 1
fi

# Restart Docker containers using docker-compose
echo "Restarting classification-agent containers..." | tee -a "$LOG_FILE"
cd "$PROJECT_DIR/classification-agent" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    echo "Classification-agent containers restarted successfully" | tee -a "$LOG_FILE"
else
    echo "ERROR: Failed to restart classification-agent containers" | tee -a "$LOG_FILE"
    exit 1
fi

echo "Restarting haproxy containers..." | tee -a "$LOG_FILE"
cd "$PROJECT_DIR/haproxy" || exit 1

docker compose down >> "$LOG_FILE" 2>&1

if docker compose up -d >> "$LOG_FILE" 2>&1; then
    echo "Haproxy containers restarted successfully" | tee -a "$LOG_FILE"
else
    echo "ERROR: Failed to restart haproxy containers" | tee -a "$LOG_FILE"
    exit 1
fi

# Run the Python script
cd "$PROJECT_DIR"
echo "Running Python extraction..." | tee -a "$LOG_FILE"
python3 src/main.py --since 2d --query-definition query_list_all.json --output /var/lib/pulse/daily_runs >> "$LOG_FILE" 2>&1

# Check if Python script succeeded
if [ $? -eq 0 ]; then
    echo "Python script completed successfully" | tee -a "$LOG_FILE"
else
    echo "Python script failed with exit code $?" | tee -a "$LOG_FILE"
fi

# Calculate duration
END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))
HOURS=$((DURATION / 3600))
MINUTES=$(((DURATION % 3600) / 60))
SECONDS=$((DURATION % 60))

echo "Daily job completed in ${HOURS}h ${MINUTES}m ${SECONDS}s at $(date)" | tee -a "$LOG_FILE"