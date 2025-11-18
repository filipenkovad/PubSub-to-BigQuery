"""
GCP Connection and Permissions Validator

This script validates:
1. Service account authentication
2. GCP project access
3. Required API access (Pub/Sub, BigQuery, GCS, Dataflow)
4. Service account permissions for each service
5. Resource existence (Pub/Sub topic/subscription, BigQuery dataset, GCS bucket)

Run this before starting your pipeline to ensure everything is configured correctly.
"""

import sys
import os
from datetime import datetime

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import config


class Colors:
    """ANSI color codes for terminal output."""
    GREEN = '\033[92m'
    RED = '\033[91m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    BOLD = '\033[1m'
    END = '\033[0m'


def print_header(text):
    """Print a section header."""
    print(f"\n{Colors.CYAN}{Colors.BOLD}{'=' * 70}{Colors.END}")
    print(f"{Colors.CYAN}{Colors.BOLD}{text}{Colors.END}")
    print(f"{Colors.CYAN}{Colors.BOLD}{'=' * 70}{Colors.END}\n")


def print_success(text):
    """Print success message."""
    print(f"{Colors.GREEN}✓ {text}{Colors.END}")


def print_error(text):
    """Print error message."""
    print(f"{Colors.RED}✗ {text}{Colors.END}")


def print_warning(text):
    """Print warning message."""
    print(f"{Colors.YELLOW}⚠ {text}{Colors.END}")


def print_info(text):
    """Print info message."""
    print(f"{Colors.BLUE}ℹ {text}{Colors.END}")


def check_authentication():
    """Check if service account authentication is configured."""
    print_header("1. Authentication Check")

    # Check environment variable
    credentials_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')

    if not credentials_path:
        print_error("GOOGLE_APPLICATION_CREDENTIALS environment variable not set")
        print_info("Set it with:")
        print_info('  export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account-key.json"')
        return False

    print_success(f"Environment variable set: {credentials_path}")

    # Check if file exists
    if not os.path.exists(credentials_path):
        print_error(f"Service account key file not found: {credentials_path}")
        return False

    print_success(f"Service account key file exists")

    # Try to read and parse the JSON
    try:
        import json
        with open(credentials_path, 'r') as f:
            creds = json.load(f)

        print_success(f"Service account email: {creds.get('client_email', 'Unknown')}")
        print_success(f"Project ID from key: {creds.get('project_id', 'Unknown')}")

    except Exception as e:
        print_error(f"Failed to read service account key: {e}")
        return False

    return True


def check_project_access():
    """Check access to GCP project."""
    print_header("2. GCP Project Access")

    try:
        from google.cloud import resourcemanager_v3

        client = resourcemanager_v3.ProjectsClient()
        project_name = f"projects/{config.PROJECT_ID}"

        project = client.get_project(name=project_name)
        print_success(f"Successfully accessed project: {config.PROJECT_ID}")
        print_info(f"  Display name: {project.display_name}")
        print_info(f"  State: {project.state.name}")

        return True

    except Exception as e:
        print_error(f"Cannot access project {config.PROJECT_ID}: {e}")
        print_info("Make sure:")
        print_info("  1. Project ID is correct in config.py")
        print_info("  2. Service account has permission to access this project")
        return False


def check_pubsub():
    """Check Pub/Sub access and resources."""
    print_header("3. Pub/Sub Access")

    try:
        from google.cloud import pubsub_v1

        # Check topic
        publisher = pubsub_v1.PublisherClient()
        topic_path = publisher.topic_path(config.PROJECT_ID, config.PUBSUB_TOPIC)

        try:
            topic = publisher.get_topic(request={"topic": topic_path})
            print_success(f"Topic exists: {config.PUBSUB_TOPIC}")
        except Exception as e:
            print_warning(f"Topic '{config.PUBSUB_TOPIC}' not found: {e}")
            print_info("Create it with:")
            print_info(f"  gcloud pubsub topics create {config.PUBSUB_TOPIC}")

        # Check subscription
        subscriber = pubsub_v1.SubscriberClient()
        subscription_path = subscriber.subscription_path(config.PROJECT_ID, config.PUBSUB_SUBSCRIPTION)

        try:
            subscription = subscriber.get_subscription(request={"subscription": subscription_path})
            print_success(f"Subscription exists: {config.PUBSUB_SUBSCRIPTION}")
            print_info(f"  Topic: {subscription.topic}")
            print_info(f"  Ack deadline: {subscription.ack_deadline_seconds}s")
        except Exception as e:
            print_warning(f"Subscription '{config.PUBSUB_SUBSCRIPTION}' not found: {e}")
            print_info("Create it with:")
            print_info(f"  gcloud pubsub subscriptions create {config.PUBSUB_SUBSCRIPTION} --topic={config.PUBSUB_TOPIC}")

        # Test publish permission
        try:
            test_message = b'{"test": "message"}'
            future = publisher.publish(topic_path, test_message)
            message_id = future.result(timeout=5)
            print_success(f"Successfully published test message (ID: {message_id})")
        except Exception as e:
            print_error(f"Cannot publish to topic: {e}")
            print_info("Service account needs 'Pub/Sub Publisher' role")
            return False

        return True

    except Exception as e:
        print_error(f"Pub/Sub API error: {e}")
        print_info("Enable Pub/Sub API with:")
        print_info("  gcloud services enable pubsub.googleapis.com")
        return False


def check_bigquery():
    """Check BigQuery access and resources."""
    print_header("4. BigQuery Access")

    try:
        from google.cloud import bigquery

        client = bigquery.Client(project=config.PROJECT_ID)

        # Check dataset
        dataset_id = f"{config.PROJECT_ID}.{config.BIGQUERY_DATASET}"

        try:
            dataset = client.get_dataset(dataset_id)
            print_success(f"Dataset exists: {config.BIGQUERY_DATASET}")
            print_info(f"  Location: {dataset.location}")
            print_info(f"  Created: {dataset.created}")
        except Exception as e:
            print_warning(f"Dataset '{config.BIGQUERY_DATASET}' not found: {e}")
            print_info("Create it with:")
            print_info(f"  bq mk --dataset --location=US {config.BIGQUERY_DATASET}")

        # Check tables
        tables = ["orders", "inventory", "user_activity"]
        for table_name in tables:
            table_id = f"{dataset_id}.{table_name}"
            try:
                table = client.get_table(table_id)
                print_success(f"Table exists: {table_name} ({table.num_rows} rows)")
            except Exception as e:
                print_warning(f"Table '{table_name}' not found")
                print_info(f"Run sql/create_tables.sql to create tables")

        # Test query permission
        try:
            query = f"SELECT 1 as test"
            query_job = client.query(query)
            result = list(query_job.result())
            print_success("Successfully ran test query")
        except Exception as e:
            print_error(f"Cannot run queries: {e}")
            print_info("Service account needs 'BigQuery Job User' role")
            return False

        return True

    except Exception as e:
        print_error(f"BigQuery API error: {e}")
        print_info("Enable BigQuery API with:")
        print_info("  gcloud services enable bigquery.googleapis.com")
        return False


def check_storage():
    """Check Cloud Storage access and resources."""
    print_header("5. Cloud Storage Access")

    try:
        from google.cloud import storage

        client = storage.Client(project=config.PROJECT_ID)

        # Check bucket
        try:
            bucket = client.get_bucket(config.BUCKET_NAME)
            print_success(f"Bucket exists: {config.BUCKET_NAME}")
            print_info(f"  Location: {bucket.location}")
            print_info(f"  Storage class: {bucket.storage_class}")
        except Exception as e:
            print_warning(f"Bucket '{config.BUCKET_NAME}' not found: {e}")
            print_info("Create it with:")
            print_info(f"  gsutil mb -l US gs://{config.BUCKET_NAME}")
            return False

        # Test write permission
        try:
            test_blob = bucket.blob(f"test/connection_test_{datetime.now().strftime('%Y%m%d%H%M%S')}.txt")
            test_blob.upload_from_string("Connection test successful")
            print_success("Successfully wrote test file to bucket")

            # Clean up
            test_blob.delete()
            print_success("Successfully deleted test file from bucket")

        except Exception as e:
            print_error(f"Cannot write to bucket: {e}")
            print_info("Service account needs 'Storage Object Admin' role")
            return False

        return True

    except Exception as e:
        print_error(f"Cloud Storage API error: {e}")
        print_info("Enable Cloud Storage API with:")
        print_info("  gcloud services enable storage-api.googleapis.com")
        return False


def check_dataflow():
    """Check Dataflow API access."""
    print_header("6. Dataflow API Access")

    try:
        from googleapiclient import discovery
        from google.auth import default

        credentials, project = default()

        service = discovery.build('dataflow', 'v1b3', credentials=credentials)

        # Try to list jobs (this tests API access)
        request = service.projects().locations().jobs().list(
            projectId=config.PROJECT_ID,
            location=config.REGION
        )
        response = request.execute()

        print_success("Dataflow API is accessible")

        jobs = response.get('jobs', [])
        if jobs:
            print_info(f"Found {len(jobs)} existing Dataflow job(s)")
            for job in jobs[:3]:  # Show first 3
                print_info(f"  - {job.get('name')} ({job.get('currentState')})")
        else:
            print_info("No existing Dataflow jobs found")

        return True

    except Exception as e:
        print_error(f"Dataflow API error: {e}")
        print_info("Enable Dataflow API with:")
        print_info("  gcloud services enable dataflow.googleapis.com")
        return False


def check_compute_engine():
    """Check Compute Engine API access (required for Dataflow)."""
    print_header("7. Compute Engine API Access")

    try:
        from googleapiclient import discovery
        from google.auth import default

        credentials, project = default()

        service = discovery.build('compute', 'v1', credentials=credentials)

        # Try to list regions (this tests API access)
        request = service.regions().list(project=config.PROJECT_ID)
        response = request.execute()

        print_success("Compute Engine API is accessible")
        print_info(f"Available regions: {len(response.get('items', []))}")

        # Check if our region exists
        regions = [r['name'] for r in response.get('items', [])]
        if config.REGION in regions:
            print_success(f"Configured region '{config.REGION}' is valid")
        else:
            print_warning(f"Region '{config.REGION}' not found")
            print_info(f"Available regions include: {', '.join(regions[:5])}")

        return True

    except Exception as e:
        print_error(f"Compute Engine API error: {e}")
        print_info("Enable Compute Engine API with:")
        print_info("  gcloud services enable compute.googleapis.com")
        return False


def check_iam_permissions():
    """Check IAM permissions summary."""
    print_header("8. IAM Permissions Summary")

    print_info("Your service account should have the following roles:")
    print_info("")
    print_info("  ✓ roles/pubsub.subscriber    - Read from Pub/Sub")
    print_info("  ✓ roles/pubsub.publisher     - Publish to Pub/Sub (for testing)")
    print_info("  ✓ roles/bigquery.dataEditor  - Write to BigQuery tables")
    print_info("  ✓ roles/bigquery.jobUser     - Run BigQuery jobs")
    print_info("  ✓ roles/storage.objectAdmin  - Write to GCS")
    print_info("  ✓ roles/dataflow.worker      - Run Dataflow workers")
    print_info("")

    try:
        import json
        credentials_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
        with open(credentials_path, 'r') as f:
            creds = json.load(f)

        service_account = creds.get('client_email')
        print_info(f"Service account: {service_account}")
        print_info("")
        print_info("To grant these roles, run:")
        print_info(f"  gcloud projects add-iam-policy-binding {config.PROJECT_ID} \\")
        print_info(f"    --member='serviceAccount:{service_account}' \\")
        print_info(f"    --role='roles/pubsub.subscriber'")
        print_info("")
        print_info("Repeat for each role listed above.")

    except Exception as e:
        print_warning(f"Could not read service account email: {e}")

    return True


def main():
    """Run all checks."""
    print(f"\n{Colors.BOLD}{Colors.CYAN}")
    print("╔════════════════════════════════════════════════════════════════════╗")
    print("║         GCP Connection & Permissions Validator                     ║")
    print("║         PubSub → Dataflow → BigQuery Pipeline                      ║")
    print("╚════════════════════════════════════════════════════════════════════╝")
    print(f"{Colors.END}")

    print_info(f"Project ID: {config.PROJECT_ID}")
    print_info(f"Region: {config.REGION}")
    print_info(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    # Run all checks
    results = {
        "Authentication": check_authentication(),
        "Project Access": check_project_access(),
        "Pub/Sub": check_pubsub(),
        "BigQuery": check_bigquery(),
        "Cloud Storage": check_storage(),
        "Dataflow API": check_dataflow(),
        "Compute Engine API": check_compute_engine(),
        "IAM Permissions": check_iam_permissions(),
    }

    # Summary
    print_header("Summary")

    passed = sum(1 for v in results.values() if v)
    total = len(results)

    for check, result in results.items():
        if result:
            print_success(f"{check}: PASSED")
        else:
            print_error(f"{check}: FAILED")

    print(f"\n{Colors.BOLD}Results: {passed}/{total} checks passed{Colors.END}\n")

    if passed == total:
        print(f"{Colors.GREEN}{Colors.BOLD}✓ All checks passed! You're ready to run the pipeline.{Colors.END}\n")
        return 0
    else:
        print(f"{Colors.RED}{Colors.BOLD}✗ Some checks failed. Please fix the issues above before running the pipeline.{Colors.END}\n")
        return 1


if __name__ == "__main__":
    try:
        exit_code = main()
        sys.exit(exit_code)
    except KeyboardInterrupt:
        print(f"\n\n{Colors.YELLOW}Interrupted by user{Colors.END}")
        sys.exit(1)
    except Exception as e:
        print(f"\n{Colors.RED}Unexpected error: {e}{Colors.END}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
