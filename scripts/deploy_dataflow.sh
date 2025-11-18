#!/bin/bash

# Deploy the Dataflow pipeline to GCP using DataflowRunner
# This runs the pipeline on Google Cloud Platform

echo "=========================================="
echo "Deploying Pipeline to GCP Dataflow"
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

# Get configuration values
PROJECT_ID=$(python -c 'from src import config; print(config.PROJECT_ID)')
REGION=$(python -c 'from src import config; print(config.REGION)')
BUCKET=$(python -c 'from src import config; print(config.BUCKET_NAME)')
TEMP_LOCATION=$(python -c 'from src import config; print(config.GCS_TEMP_LOCATION)')
STAGING_LOCATION=$(python -c 'from src import config; print(config.GCS_STAGING_LOCATION)')
JOB_NAME=$(python -c 'from src import config; print(config.JOB_NAME_PREFIX)')-$(date +%Y%m%d-%H%M%S)

echo "Configuration:"
echo "  Project ID: $PROJECT_ID"
echo "  Region: $REGION"
echo "  Bucket: $BUCKET"
echo "  Job Name: $JOB_NAME"
echo ""

# Validate configuration
if [ "$PROJECT_ID" == "your-project-id" ]; then
    echo "Error: Please update config.py with your GCP project ID"
    exit 1
fi

echo "Deploying pipeline to Dataflow..."
echo ""

# Run pipeline with DataflowRunner
python -m src.pipeline \
    --runner DataflowRunner \
    --project "$PROJECT_ID" \
    --region "$REGION" \
    --temp_location "$TEMP_LOCATION" \
    --staging_location "$STAGING_LOCATION" \
    --job_name "$JOB_NAME" \
    --setup_file ./setup.py \
    --service_account_email dataflow-pipeline-sa@ai-data-analytics-385614.iam.gserviceaccount.com \
    --max_num_workers 10 \
    --machine_type n1-standard-2 \
    --autoscaling_algorithm THROUGHPUT_BASED \
    --streaming

echo ""
echo "=========================================="
echo "Pipeline deployed successfully!"
echo "=========================================="
echo ""
echo "Monitor your pipeline at:"
echo "https://console.cloud.google.com/dataflow/jobs/$REGION/$JOB_NAME?project=$PROJECT_ID"
echo ""
echo "To stop the job, go to the Dataflow console and click 'STOP'"
echo "=========================================="
