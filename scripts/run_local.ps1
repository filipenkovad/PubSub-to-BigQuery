# PowerShell script to run the Dataflow pipeline locally using DirectRunner
# This is for testing and development purposes on Windows

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Running Pipeline Locally (DirectRunner)" -ForegroundColor Cyan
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

Write-Host "Starting pipeline..." -ForegroundColor Green
Write-Host ""

# Get configuration values
$PROJECT_ID = python -c "from src import config; print(config.PROJECT_ID)"
$REGION = python -c "from src import config; print(config.REGION)"

# Run pipeline with DirectRunner in streaming mode
python -m src.pipeline `
    --runner DirectRunner `
    --project $PROJECT_ID `
    --region $REGION `
    --streaming

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Pipeline execution completed" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
