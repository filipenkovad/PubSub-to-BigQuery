"""
Configuration settings for the Dataflow pipeline.

Update these values to match your GCP project setup.
"""

import os

# ============================================
# GCP Project Configuration
# ============================================

# IMPORTANT: Replace with your GCP project ID
PROJECT_ID = os.getenv("GCP_PROJECT_ID", "your-project-id")

# GCP Region for Dataflow jobs
REGION = os.getenv("GCP_REGION", "us-central1")


# ============================================
# Pub/Sub Configuration
# ============================================

# Pub/Sub topic name (events are published here)
PUBSUB_TOPIC = "backend-events-topic"

# Pub/Sub subscription name (pipeline reads from here)
PUBSUB_SUBSCRIPTION = "backend-events-topic-sub"

# Full subscription path
SUBSCRIPTION_PATH = f"projects/{PROJECT_ID}/subscriptions/{PUBSUB_SUBSCRIPTION}"


# ============================================
# BigQuery Configuration
# ============================================

# BigQuery dataset name
BIGQUERY_DATASET = "event_data"

# BigQuery table names
BIGQUERY_TABLES = {
    "order": "orders",
    "inventory": "inventory",
    "user_activity": "user_activity",
}

# Full table references
def get_table_spec(event_type):
    """Get full BigQuery table specification."""
    table_name = BIGQUERY_TABLES.get(event_type, event_type)
    return f"{PROJECT_ID}:{BIGQUERY_DATASET}.{table_name}"


# ============================================
# Cloud Storage Configuration
# ============================================

# GCS bucket name (without gs:// prefix)
# IMPORTANT: Replace with your bucket name
BUCKET_NAME = os.getenv("GCS_BUCKET", f"{PROJECT_ID}-events-output")

# GCS output path for events
GCS_OUTPUT_PATH = f"gs://{BUCKET_NAME}/output"

# GCS temp location for Dataflow
GCS_TEMP_LOCATION = f"gs://{BUCKET_NAME}/temp"

# GCS staging location for Dataflow
GCS_STAGING_LOCATION = f"gs://{BUCKET_NAME}/staging"


# ============================================
# Pipeline Configuration
# ============================================

# Window duration for batching (in seconds)
WINDOW_DURATION = 60  # 1 minute windows

# Maximum number of files per bundle (for GCS writes)
MAX_FILES_PER_BUNDLE = 100

# Number of shards for GCS output
NUM_SHARDS = 1

# Pipeline job name prefix
JOB_NAME_PREFIX = "pubsub-to-bigquery"


# ============================================
# Dataflow Runner Options
# ============================================

# Machine type for Dataflow workers
MACHINE_TYPE = "n1-standard-2"

# Maximum number of workers
MAX_NUM_WORKERS = 10

# Disk size per worker (in GB)
DISK_SIZE_GB = 30

# Autoscaling algorithm
AUTOSCALING_ALGORITHM = "THROUGHPUT_BASED"


# ============================================
# Validation
# ============================================

def validate_config():
    """
    Validate configuration settings.
    Raises ValueError if critical settings are missing or invalid.
    """
    if PROJECT_ID == "your-project-id":
        raise ValueError(
            "PROJECT_ID not configured! Please update config.py with your GCP project ID."
        )

    if "your-project-id" in BUCKET_NAME:
        print(f"Warning: BUCKET_NAME contains placeholder. Using: {BUCKET_NAME}")

    print(f"Configuration validated:")
    print(f"  Project ID: {PROJECT_ID}")
    print(f"  Region: {REGION}")
    print(f"  Subscription: {SUBSCRIPTION_PATH}")
    print(f"  Dataset: {BIGQUERY_DATASET}")
    print(f"  Bucket: {BUCKET_NAME}")
    print(f"  Output Path: {GCS_OUTPUT_PATH}")


if __name__ == "__main__":
    # Test configuration
    validate_config()
    print("\nTable specifications:")
    for event_type in BIGQUERY_TABLES.keys():
        print(f"  {event_type}: {get_table_spec(event_type)}")
