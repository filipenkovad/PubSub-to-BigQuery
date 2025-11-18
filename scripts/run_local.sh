#!/bin/bash

# Run the Dataflow pipeline locally using DirectRunner
# This is for testing and development purposes

echo "=========================================="
echo "Running Pipeline Locally (DirectRunner)"
echo "=========================================="

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "Warning: Virtual environment not found"
    echo "Creating virtual environment..."
    python -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
else
    source venv/bin/activate
fi

# Check if service account key exists
if [ ! -f "service-account-key.json" ]; then
    echo "Error: service-account-key.json not found"
    echo "Please download your service account key and save it as service-account-key.json"
    exit 1
fi

# Set environment variable
export GOOGLE_APPLICATION_CREDENTIALS="$(pwd)/service-account-key.json"

echo "Starting pipeline..."
echo ""

# Run pipeline with DirectRunner in streaming mode
python -m src.pipeline \
    --runner DirectRunner \
    --project "$(python -c 'from src import config; print(config.PROJECT_ID)')" \
    --region "$(python -c 'from src import config; print(config.REGION)')" \
    --streaming

echo ""
echo "=========================================="
echo "Pipeline execution completed"
echo "=========================================="
