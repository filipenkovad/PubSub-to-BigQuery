# PowerShell script to publish test events to Pub/Sub
# This script sets up credentials and runs the test publisher

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Publishing Test Events to Pub/Sub" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan

# Activate virtual environment
& ".\venv\Scripts\Activate.ps1"

# Set environment variable
$env:GOOGLE_APPLICATION_CREDENTIALS = Join-Path $PSScriptRoot "service-account-key.json"

# Check if service account key exists
if (-Not (Test-Path $env:GOOGLE_APPLICATION_CREDENTIALS)) {
    Write-Host "Error: service-account-key.json not found" -ForegroundColor Red
    Write-Host "Expected location: $env:GOOGLE_APPLICATION_CREDENTIALS" -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "Publishing events..." -ForegroundColor Green
Write-Host ""

# Run the test publisher with any arguments passed to this script
python -m tests.test_publisher $args

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Done!" -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Cyan
