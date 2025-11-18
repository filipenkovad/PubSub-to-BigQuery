"""
Data transformation functions for the Dataflow pipeline.

This module contains:
- JSON parsing
- Data validation
- Schema transformation
- Timestamp handling
- Event routing
"""

import json
import logging
from datetime import datetime
from typing import Dict, Any, Optional

import apache_beam as beam
from apache_beam.io.gcp.internal.clients import bigquery


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ParsePubSubMessage(beam.DoFn):
    """
    Parse Pub/Sub messages and extract JSON data.
    """

    def process(self, element):
        """
        Parse a Pub/Sub message.

        Args:
            element: Pub/Sub message (bytes when with_attributes=False)

        Yields:
            dict: Parsed JSON data
        """
        try:
            # Decode message data
            # When with_attributes=False, element is already bytes
            if isinstance(element, bytes):
                message_data = element.decode("utf-8")
            else:
                # When with_attributes=True, element has .data attribute
                message_data = element.data.decode("utf-8")

            # Parse JSON
            event = json.loads(message_data)

            # Validate that event_type exists
            if "event_type" not in event:
                logger.error(f"Missing event_type in message: {message_data}")
                return

            yield event

        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse JSON: {e}. Message: {element.data}")
        except Exception as e:
            logger.error(f"Error processing message: {e}")


class AddIngestionTimestamp(beam.DoFn):
    """
    Add ingestion timestamp and partition date to events.
    """

    def process(self, element):
        """
        Add ingestion_timestamp and partition_date fields.

        Args:
            element: Event dictionary

        Yields:
            dict: Event with added fields
        """
        try:
            # Add ingestion timestamp (current time)
            now = datetime.utcnow()
            element["ingestion_timestamp"] = now.isoformat()

            # Add partition date (based on ingestion time)
            element["partition_date"] = now.date().isoformat()

            yield element

        except Exception as e:
            logger.error(f"Error adding timestamps: {e}. Event: {element}")


class ValidateEvent(beam.DoFn):
    """
    Validate event data against expected schema.
    """

    def __init__(self):
        super().__init__()
        self.valid_event_types = {"order", "inventory", "user_activity"}

    def process(self, element):
        """
        Validate event data.

        Args:
            element: Event dictionary

        Yields:
            dict: Valid event or logs error
        """
        try:
            event_type = element.get("event_type")

            # Validate event type
            if event_type not in self.valid_event_types:
                logger.warning(f"Invalid event_type: {event_type}")
                return

            # Event-specific validation
            if event_type == "order":
                if not self._validate_order(element):
                    return
            elif event_type == "inventory":
                if not self._validate_inventory(element):
                    return
            elif event_type == "user_activity":
                if not self._validate_user_activity(element):
                    return

            yield element

        except Exception as e:
            logger.error(f"Validation error: {e}. Event: {element}")

    def _validate_order(self, event: Dict[str, Any]) -> bool:
        """Validate order event."""
        required_fields = ["order_id", "customer_id", "order_date", "status", "items", "total_amount"]
        return all(field in event for field in required_fields)

    def _validate_inventory(self, event: Dict[str, Any]) -> bool:
        """Validate inventory event."""
        required_fields = ["inventory_id", "product_id", "warehouse_id", "quantity_change", "reason", "timestamp"]
        return all(field in event for field in required_fields)

    def _validate_user_activity(self, event: Dict[str, Any]) -> bool:
        """Validate user activity event."""
        required_fields = ["user_id", "activity_type", "timestamp"]
        return all(field in event for field in required_fields)


class FormatForBigQuery(beam.DoFn):
    """
    Format events for BigQuery insertion.
    Ensures proper data types and structure.
    """

    def process(self, element):
        """
        Format event for BigQuery.

        Args:
            element: Event dictionary

        Yields:
            dict: Formatted event
        """
        try:
            event_type = element.get("event_type")

            if event_type == "order":
                formatted = self._format_order(element)
            elif event_type == "inventory":
                formatted = self._format_inventory(element)
            elif event_type == "user_activity":
                formatted = self._format_user_activity(element)
            else:
                logger.warning(f"Unknown event type: {event_type}")
                return

            yield formatted

        except Exception as e:
            logger.error(f"Formatting error: {e}. Event: {element}")

    def _format_order(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Format order event for BigQuery."""
        return {
            "event_type": event.get("event_type"),
            "order_id": event.get("order_id"),
            "customer_id": event.get("customer_id"),
            "order_date": event.get("order_date"),
            "status": event.get("status"),
            "items": event.get("items", []),
            "shipping_address": event.get("shipping_address", {}),
            "total_amount": float(event.get("total_amount", 0.0)),
            "ingestion_timestamp": event.get("ingestion_timestamp"),
            "partition_date": event.get("partition_date"),
        }

    def _format_inventory(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Format inventory event for BigQuery."""
        return {
            "event_type": event.get("event_type"),
            "inventory_id": event.get("inventory_id"),
            "product_id": event.get("product_id"),
            "warehouse_id": event.get("warehouse_id"),
            "quantity_change": int(event.get("quantity_change", 0)),
            "reason": event.get("reason"),
            "timestamp": event.get("timestamp"),
            "ingestion_timestamp": event.get("ingestion_timestamp"),
            "partition_date": event.get("partition_date"),
        }

    def _format_user_activity(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Format user activity event for BigQuery."""
        return {
            "event_type": event.get("event_type"),
            "user_id": event.get("user_id"),
            "activity_type": event.get("activity_type"),
            "ip_address": event.get("ip_address"),
            "user_agent": event.get("user_agent"),
            "timestamp": event.get("timestamp"),
            "metadata": event.get("metadata"),
            "ingestion_timestamp": event.get("ingestion_timestamp"),
            "partition_date": event.get("partition_date"),
        }


class FormatForGCS(beam.DoFn):
    """
    Format events for GCS storage (JSON format).
    """

    def process(self, element):
        """
        Convert event to JSON string for GCS.

        Args:
            element: Event dictionary

        Yields:
            str: JSON string
        """
        try:
            # Convert to JSON string
            json_string = json.dumps(element, default=str)
            yield json_string
        except Exception as e:
            logger.error(f"Error formatting for GCS: {e}. Event: {element}")


def get_gcs_path(element, event_type):
    """
    Generate GCS file path with partitioned structure based on event type and timestamp.

    Format: output/{event_type}/{year}/{month}/{day}/{hour}/{minute}/{event_type}_{timestamp}.json

    Example: output/order/2025/02/13/09/order_20250213090000001.json

    Args:
        element: Event dictionary
        event_type: Type of event

    Returns:
        str: Full GCS file path with partitioned structure
    """
    try:
        # Parse ingestion timestamp
        timestamp_str = element.get("ingestion_timestamp", datetime.utcnow().isoformat())
        timestamp = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))

        # Build partitioned path: output/order/2025/02/13/09/
        year = timestamp.strftime("%Y")
        month = timestamp.strftime("%m")
        day = timestamp.strftime("%d")
        hour = timestamp.strftime("%H")
        minute = timestamp.strftime("%M")

        # Generate timestamp for filename: 20250213090523
        file_timestamp = timestamp.strftime("%Y%m%d%H%M%S")

        # Add microseconds for uniqueness
        microseconds = timestamp.strftime("%f")[:3]  # First 3 digits

        # Build full path with filename
        # Format: output/order/2025/02/13/09/order_20250213090523001.json
        path = f"output/{event_type}/{year}/{month}/{day}/{hour}/{minute}/{event_type}_{file_timestamp}{microseconds}.json"
        return path

    except Exception as e:
        logger.error(f"Error generating GCS path: {e}")
        # Default path with timestamp
        fallback_timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")
        return f"output/{event_type}/{event_type}_{fallback_timestamp}.json"


class AddGCSPath(beam.DoFn):
    """
    Add GCS destination path to each event for dynamic file writing.
    """

    def __init__(self, event_type):
        """
        Initialize with event type.

        Args:
            event_type: Type of event (order, inventory, user_activity)
        """
        super().__init__()
        self.event_type = event_type

    def process(self, element):
        """
        Add GCS path as tuple (path, content).

        Args:
            element: JSON string of event

        Yields:
            tuple: (file_path, json_content)
        """
        try:
            # Parse JSON back to dict to get timestamp
            event_dict = json.loads(element)

            # Get the dynamic GCS path
            gcs_path = get_gcs_path(event_dict, self.event_type)

            # Yield as (destination, content) tuple
            yield (gcs_path, element)

        except Exception as e:
            logger.error(f"Error adding GCS path: {e}")


class WriteToPartitionedGCS(beam.DoFn):
    """
    Write events to GCS with partitioned folder structure.
    """

    def __init__(self, bucket):
        """
        Initialize with bucket name.

        Args:
            bucket: GCS bucket name
        """
        super().__init__()
        self.bucket = bucket

    def process(self, path_content_tuple):
        """
        Write content to GCS at the specified path.

        Args:
            path_content_tuple: Tuple of (file_path, json_content)

        Yields:
            str: Path written to
        """
        from google.cloud import storage

        file_path, content = path_content_tuple

        try:
            # Initialize GCS client
            client = storage.Client()
            bucket_obj = client.bucket(self.bucket)

            # Create blob with the full path
            blob = bucket_obj.blob(file_path)

            # Write content
            blob.upload_from_string(content, content_type='application/json')

            full_path = f"gs://{self.bucket}/{file_path}"
            logger.info(f"Wrote to {full_path}")
            yield full_path

        except Exception as e:
            logger.error(f"Error writing to GCS: {e}. Path: {file_path}")
            # Don't raise - just log and continue


class PartitionByEventType(beam.PartitionFn):
    """
    Partition function to split events by type.
    """

    def partition_for_key(self, element, num_partitions):
        """
        Partition events based on event_type.

        Args:
            element: Event dictionary
            num_partitions: Number of partitions (should be 3)

        Returns:
            int: Partition index
        """
        event_type = element.get("event_type")

        if event_type == "order":
            return 0
        elif event_type == "inventory":
            return 1
        elif event_type == "user_activity":
            return 2
        else:
            return 0  # Default to first partition
