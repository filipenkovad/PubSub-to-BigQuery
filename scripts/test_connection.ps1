# PowerShell script to test GCP connection
# This script activates the venv and runs the connection test

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "GCP Connection & Permissions Validator" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

# Check if venv exists
if (-Not (Test-Path "venv")) {
    Write-Host "Error: Virtual environment not found!" -ForegroundColor Red
    Write-Host "Please run: python -m venv venv" -ForegroundColor Yellow
    Write-Host "Then run: pip install -r requirements.txt" -ForegroundColor Yellow
    exit 1
}

# Check if service account key exists
if (-Not (Test-Path "service-account-key.json")) {
    Write-Host "Warning: service-account-key.json not found!" -ForegroundColor Yellow
    Write-Host "Please place your service account key file in the project root." -ForegroundColor Yellow
    Write-Host ""
}

# Set environment variable for credentials
$env:GOOGLE_APPLICATION_CREDENTIALS = Join-Path $PSScriptRoot "service-account-key.json"

Write-Host "Using credentials: $env:GOOGLE_APPLICATION_CREDENTIALS" -ForegroundColor Green
Write-Host ""

# Run the test using venv Python
& ".\venv\Scripts\python.exe" -m tests.test_gcp_connection

# Show exit code
if ($LASTEXITCODE -eq 0) {
    Write-Host ""
    Write-Host "All checks passed! Ready to proceed." -ForegroundColor Green
} else {
    Write-Host ""
    Write-Host "Some checks failed. Please review the output above." -ForegroundColor Yellow
}

exit $LASTEXITCODE
