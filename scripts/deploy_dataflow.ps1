# PowerShell script to deploy the Dataflow pipeline to GCP using DataflowRunner
# This runs the pipeline on Google Cloud Platform

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Deploying Pipeline to GCP Dataflow" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan

# Check if virtual environment exists
if (-Not (Test-Path "venv")) {
    Write-Host "Warning: Virtual environment not found" -ForegroundColor Yellow
    Write-Host "Creating virtual environment..." -ForegroundColor Yellow
    python -m venv venv
    & ".\venv\Scripts\Activate.ps1"
    pip install -r requirements.txt
} else {
    & ".\venv\Scripts\Activate.ps1"
}

# Get project root directory
$ProjectRoot = Split-Path $PSScriptRoot -Parent

# Check if service account key exists in project root
$ServiceAccountKeyPath = Join-Path $ProjectRoot "service-account-key.json"
if (-Not (Test-Path $ServiceAccountKeyPath)) {
    Write-Host "Error: service-account-key.json not found in project root" -ForegroundColor Red
    Write-Host "Expected location: $ServiceAccountKeyPath" -ForegroundColor Red
    Write-Host "Please download your service account key and save it as service-account-key.json in the project root" -ForegroundColor Red
    exit 1
}

# Set environment variable
$env:GOOGLE_APPLICATION_CREDENTIALS = $ServiceAccountKeyPath

# Get configuration values
$PROJECT_ID = python -c "from src import config; print(config.PROJECT_ID)"
$REGION = python -c "from src import config; print(config.REGION)"
$BUCKET = python -c "from src import config; print(config.BUCKET_NAME)"
$TEMP_LOCATION = python -c "from src import config; print(config.GCS_TEMP_LOCATION)"
$STAGING_LOCATION = python -c "from src import config; print(config.GCS_STAGING_LOCATION)"
$TIMESTAMP = Get-Date -Format "yyyyMMdd-HHmmss"
$JOB_NAME = "pubsub-to-bigquery-$TIMESTAMP"

Write-Host "Configuration:" -ForegroundColor Yellow
Write-Host "  Project ID: $PROJECT_ID"
Write-Host "  Region: $REGION"
Write-Host "  Bucket: $BUCKET"
Write-Host "  Job Name: $JOB_NAME"
Write-Host ""

# Validate configuration
if ($PROJECT_ID -eq "your-project-id") {
    Write-Host "Error: Please update config.py with your GCP project ID" -ForegroundColor Red
    exit 1
}

Write-Host "Deploying pipeline to Dataflow..." -ForegroundColor Green
Write-Host ""

# Run pipeline with DataflowRunner
python -m src.pipeline `
    --runner DataflowRunner `
    --project $PROJECT_ID `
    --region $REGION `
    --temp_location $TEMP_LOCATION `
    --staging_location $STAGING_LOCATION `
    --job_name $JOB_NAME `
    --setup_file ./setup.py `
    --max_num_workers 10 `
    --machine_type n1-standard-2 `
    --autoscaling_algorithm THROUGHPUT_BASED `
    --streaming

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Pipeline deployed successfully!" -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Monitor your pipeline at:" -ForegroundColor Yellow
Write-Host "https://console.cloud.google.com/dataflow/jobs/$REGION/$JOB_NAME?project=$PROJECT_ID" -ForegroundColor Cyan
Write-Host ""
Write-Host "To stop the job, go to the Dataflow console and click 'STOP'" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Cyan
