# Real-Time Data Pipeline: Pub/Sub → Dataflow → BigQuery + GCS


This project implements a real-time streaming data pipeline that processes events from Google Cloud Pub/Sub using Apache Beam on Dataflow, and stores them in both BigQuery and Google Cloud Storage.

## Architecture Overview

```
Events → Pub/Sub Topic → Dataflow Pipeline → BigQuery Tables
                                          → GCS (Partitioned JSON)
```

## Event Types

The pipeline processes three types of events:
1. **Order Events** - E-commerce order transactions
2. **Inventory Events** - Warehouse inventory changes
3. **User Activity Events** - User behavior tracking

## Project Structure

```
PubSub to BigQuery/
├── README.md                    # This file
├── requirements.txt             # Python dependencies
├── .gitignore                   # Git ignore rules
├── src/                         # Source code
│   ├── __init__.py              # Package initialization
│   ├── config.py                # Configuration settings
│   ├── schemas.py               # BigQuery table schemas
│   ├── transformations.py       # Data transformation logic
│   └── pipeline.py              # Main Dataflow pipeline
├── sql/                         # SQL scripts
│   └── create_tables.sql        # BigQuery DDL statements
├── scripts/                     # Deployment and helper scripts
│   ├── run_local.sh             # Run pipeline locally (Linux/Mac)
│   ├── run_local.ps1            # Run pipeline locally (Windows)
│   ├── deploy_dataflow.sh       # Deploy to GCP Dataflow (Linux/Mac)
│   ├── deploy_dataflow.ps1      # Deploy to GCP Dataflow (Windows)
│   ├── test_connection.ps1      # Validate GCP connection
│   └── publish_test_events.ps1  # Publish test events to Pub/Sub
├── tests/                       # Testing utilities
│   ├── test_gcp_connection.py   # GCP connection validator
│   ├── test_publisher.py        # Test event publisher
│   └── sample_events.json       # Sample event data
└── docs/                        # Documentation
    └── data_model.md            # Data model documentation
```

---

## Part 1: GCP Setup (Step-by-Step)

### Prerequisites
- Google Cloud account
- Python 3.8+ installed locally


### Step 1: Enable Required APIs

1. Go to **APIs & Services** → **Library**
2. Search and enable the following APIs:
   - ✅ **Cloud Dataflow API**
   - ✅ **Pub/Sub API**
   - ✅ **BigQuery API**
   - ✅ **Cloud Storage API**
   - ✅ **Compute Engine API**


### Step 2: Create a Service Account

1. Go to **IAM & Admin** → **Service Accounts**
2. Click **"CREATE SERVICE ACCOUNT"**
3. Enter details:
   - **Service account name**: `dataflow-pipeline-sa`
   - **Service account ID**: `dataflow-pipeline-sa` (auto-generated)
   - **Description**: `Service account for Dataflow pipeline`
4. Click **"CREATE AND CONTINUE"**
5. Grant the following roles:
   - **Pub/Sub Subscriber**
   - **Pub/Sub Publisher** (for testing)
   - **BigQuery Data Editor**
   - **BigQuery Job User**
   - **Storage Object Admin**
   - **Dataflow Worker**
6. Click **"CONTINUE"** then **"DONE"**

### Step 3: Create Service Account Key

1. In the Service Accounts list, find `dataflow-pipeline-sa`
2. Click the three dots (⋮) → **Manage keys**
3. Click **"ADD KEY"** → **"Create new key"**
4. Select **JSON** format
5. Click **"CREATE"**
6. Save the downloaded JSON file to project directory as `service-account-key.json`

**IMPORTANT**: Never commit this file to Git! It's already in `.gitignore`.

### Step 4: Set Environment Variable

**Windows (PowerShell)**:
```powershell
$env:GOOGLE_APPLICATION_CREDENTIALS="C:\path\to\your\service-account-key.json"
```

**Windows (Command Prompt)**:
```cmd
set GOOGLE_APPLICATION_CREDENTIALS=C:\path\to\your\service-account-key.json
```

**Linux/Mac**:
```bash
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account-key.json"
```

---

## Part 2: Local Development Setup

### Step 1: Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Step 2: Configure the Project

1. Open `src/config.py`
2. Update the following variables:
   ```python
   PROJECT_ID = os.getenv("GCP_PROJECT_ID", "project-id")
   REGION = os.getenv("GCP_REGION", "project-region")
   ```

### Step 3: Validate GCP Connection

**IMPORTANT**: Before running the pipeline, validate GCP connection and permissions.

**Easy way (Windows):**
```powershell
.\scripts\test_connection.ps1
```

**Or activate venv manually first:**
```powershell
.\venv\Scripts\Activate.ps1
python -m tests.test_gcp_connection
```

This script will check:
- ✓ Service account authentication
- ✓ GCP project access
- ✓ Pub/Sub API and permissions
- ✓ BigQuery API and permissions
- ✓ Cloud Storage API and permissions
- ✓ Dataflow API access
- ✓ Compute Engine API access
- ✓ All required resources exist


If any checks fail, the script will provide specific instructions on how to fix them.

### Step 4: Test with Sample Events

Run the test publisher to send sample events:

```bash
python -m tests.test_publisher
```

This will publish 10 sample events (orders, inventory, user activity) to Pub/Sub topic.

---

## Part 3: Running the Pipeline

### Option A: Run Locally (DirectRunner)

For testing and development:

**Windows (PowerShell)**:
```powershell
.\scripts\run_local.ps1
```

**Linux/Mac**:
```bash
chmod +x scripts/run_local.sh
./scripts/run_local.sh
```

Or run directly:
```bash
python -m src.pipeline --runner DirectRunner
```

This runs the pipeline on local machine. Good for testing but limited throughput.

### Option B: Deploy to GCP Dataflow (DataflowRunner)

For production-like execution:

**Windows (PowerShell)**:
```powershell
.\scripts\deploy_dataflow.ps1
```

**Linux/Mac**:
```bash
chmod +x scripts/deploy_dataflow.sh
./scripts/deploy_dataflow.sh
```

Or run directly:
```bash
python -m src.pipeline \
  --runner DataflowRunner \
  --project YOUR_PROJECT_ID \
  --region us-central1 \
  --temp_location gs://YOUR_BUCKET/temp \
  --staging_location gs://YOUR_BUCKET/staging
```

### Step 4: Monitor the Pipeline

1. Go to **Dataflow** in GCP Console
2. Click on your job (e.g., `pubsub-to-bigquery-TIMESTAMP`)
3. Monitor:
   - Job graph
   - Worker logs
   - Throughput metrics

---

## Part 4: Verify the Results

### Verify BigQuery Data

1. Go to **BigQuery** console
2. Run queries:

```sql
-- Check orders table
SELECT * FROM `YOUR_PROJECT_ID.event_data.orders` LIMIT 10;

-- Check inventory table
SELECT * FROM `YOUR_PROJECT_ID.event_data.inventory` LIMIT 10;

-- Check user activity table
SELECT * FROM `YOUR_PROJECT_ID.event_data.user_activity` LIMIT 10;

-- Count records by event type
SELECT 'orders' as table_name, COUNT(*) as count FROM `YOUR_PROJECT_ID.event_data.orders`
UNION ALL
SELECT 'inventory', COUNT(*) FROM `YOUR_PROJECT_ID.event_data.inventory`
UNION ALL
SELECT 'user_activity', COUNT(*) FROM `YOUR_PROJECT_ID.event_data.user_activity`;
```

### Verify GCS Data

1. Go to **Cloud Storage** → Your bucket
2. Navigate to `output/` folder
3. Check for partitioned structure:
   ```
   output/
   ├── order/
   │   └── 2025/
   │       └── 02/
   │           └── 13/
   │               └── order_20250213_120000_*.json
   ├── inventory/
   │   └── 2025/...
   └── user_activity/
       └── 2025/...
   ```

---

## Part 5: Testing with Sample Data

### Send Test Events

Run the test publisher multiple times to generate more data:

```bash
# Send 10 events
python -m tests.test_publisher

# Send 100 events
python -m tests.test_publisher --count 100

# Send events continuously
python -m tests.test_publisher --continuous --interval 5
```

## Technical Details

### Pipeline Features
- ✅ Streaming ingestion from Pub/Sub
- ✅ Event routing by event_type
- ✅ JSON parsing and validation
- ✅ Automatic timestamp addition
- ✅ Parallel writes to BigQuery and GCS
- ✅ Date-based partitioning in GCS
- ✅ Support for nested/repeated fields
- ✅ Configurable windowing
- ✅ Error handling and logging

### BigQuery Schema Features
- ✅ Date partitioning for cost optimization
- ✅ Clustering on key fields
- ✅ STRUCT types for nested data
- ✅ ARRAY types for repeated data
- ✅ Ingestion timestamp tracking

## Next Steps / Enhancements

For production use, consider adding:
- Dead-letter queue for failed messages
- Data quality validation
- Monitoring and alerting
- CI/CD pipeline
- Unit and integration tests
- Schema evolution handling
- Exactly-once processing semantics