"""
BigQuery table schemas for the event data pipeline.

This module defines the schemas for all three event types:
- Orders
- Inventory
- User Activity
"""

from google.cloud import bigquery


# Schema for Orders table
ORDERS_SCHEMA = [
    bigquery.SchemaField("event_type", "STRING", mode="REQUIRED", description="Type of event (order)"),
    bigquery.SchemaField("order_id", "STRING", mode="REQUIRED", description="Unique order identifier"),
    bigquery.SchemaField("customer_id", "STRING", mode="REQUIRED", description="Customer identifier"),
    bigquery.SchemaField("order_date", "TIMESTAMP", mode="REQUIRED", description="Order timestamp"),
    bigquery.SchemaField("status", "STRING", mode="REQUIRED", description="Order status (pending, processing, shipped, delivered)"),
    bigquery.SchemaField(
        "items",
        "RECORD",
        mode="REPEATED",
        description="Array of order items",
        fields=[
            bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("product_name", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("quantity", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("price", "FLOAT", mode="REQUIRED"),
        ],
    ),
    bigquery.SchemaField(
        "shipping_address",
        "RECORD",
        mode="REQUIRED",
        description="Shipping address details",
        fields=[
            bigquery.SchemaField("street", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("city", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("country", "STRING", mode="NULLABLE"),
        ],
    ),
    bigquery.SchemaField("total_amount", "FLOAT", mode="REQUIRED", description="Total order amount"),
    bigquery.SchemaField("ingestion_timestamp", "TIMESTAMP", mode="REQUIRED", description="Pipeline ingestion timestamp"),
    bigquery.SchemaField("partition_date", "DATE", mode="REQUIRED", description="Partition date for table partitioning"),
]


# Schema for Inventory table
INVENTORY_SCHEMA = [
    bigquery.SchemaField("event_type", "STRING", mode="REQUIRED", description="Type of event (inventory)"),
    bigquery.SchemaField("inventory_id", "STRING", mode="REQUIRED", description="Unique inventory event identifier"),
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED", description="Product identifier"),
    bigquery.SchemaField("warehouse_id", "STRING", mode="REQUIRED", description="Warehouse identifier"),
    bigquery.SchemaField("quantity_change", "INTEGER", mode="REQUIRED", description="Change in quantity (-100 to 100)"),
    bigquery.SchemaField("reason", "STRING", mode="REQUIRED", description="Reason for inventory change"),
    bigquery.SchemaField("timestamp", "TIMESTAMP", mode="REQUIRED", description="Event timestamp"),
    bigquery.SchemaField("ingestion_timestamp", "TIMESTAMP", mode="REQUIRED", description="Pipeline ingestion timestamp"),
    bigquery.SchemaField("partition_date", "DATE", mode="REQUIRED", description="Partition date for table partitioning"),
]


# Schema for User Activity table
USER_ACTIVITY_SCHEMA = [
    bigquery.SchemaField("event_type", "STRING", mode="REQUIRED", description="Type of event (user_activity)"),
    bigquery.SchemaField("user_id", "STRING", mode="REQUIRED", description="User identifier"),
    bigquery.SchemaField("activity_type", "STRING", mode="REQUIRED", description="Type of user activity"),
    bigquery.SchemaField("ip_address", "STRING", mode="NULLABLE", description="User IP address"),
    bigquery.SchemaField("user_agent", "STRING", mode="NULLABLE", description="User agent string"),
    bigquery.SchemaField("timestamp", "TIMESTAMP", mode="REQUIRED", description="Event timestamp"),
    bigquery.SchemaField(
        "metadata",
        "RECORD",
        mode="NULLABLE",
        description="Additional metadata",
        fields=[
            bigquery.SchemaField("session_id", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("platform", "STRING", mode="NULLABLE"),
        ],
    ),
    bigquery.SchemaField("ingestion_timestamp", "TIMESTAMP", mode="REQUIRED", description="Pipeline ingestion timestamp"),
    bigquery.SchemaField("partition_date", "DATE", mode="REQUIRED", description="Partition date for table partitioning"),
]


# Schema mappings for easier access
SCHEMA_MAP = {
    "order": ORDERS_SCHEMA,
    "inventory": INVENTORY_SCHEMA,
    "user_activity": USER_ACTIVITY_SCHEMA,
}


def get_schema(event_type):
    """
    Get the BigQuery schema for a specific event type.

    Args:
        event_type (str): The event type ('order', 'inventory', 'user_activity')

    Returns:
        list: List of BigQuery SchemaField objects

    Raises:
        ValueError: If event_type is not recognized
    """
    if event_type not in SCHEMA_MAP:
        raise ValueError(f"Unknown event type: {event_type}. Must be one of {list(SCHEMA_MAP.keys())}")
    return SCHEMA_MAP[event_type]


def get_table_name(event_type):
    """
    Get the BigQuery table name for a specific event type.

    Args:
        event_type (str): The event type

    Returns:
        str: Table name
    """
    table_map = {
        "order": "orders",
        "inventory": "inventory",
        "user_activity": "user_activity",
    }
    return table_map.get(event_type, event_type)


def convert_schema_to_beam_dict(schema_fields):
    """
    Convert BigQuery SchemaField objects to Apache Beam's dictionary format.

    Args:
        schema_fields: List of BigQuery SchemaField objects

    Returns:
        dict: Schema in Beam's table schema dictionary format
    """
    def field_to_dict(field):
        """Convert a single SchemaField to dictionary format."""
        field_dict = {
            "name": field.name,
            "type": field.field_type,
            "mode": field.mode or "NULLABLE"
        }

        # Add nested fields if this is a RECORD
        if field.field_type == "RECORD" and field.fields:
            field_dict["fields"] = [field_to_dict(f) for f in field.fields]

        return field_dict

    return {"fields": [field_to_dict(f) for f in schema_fields]}


def get_beam_schema(event_type):
    """
    Get the schema in Apache Beam format for WriteToBigQuery.

    Args:
        event_type (str): The event type ('order', 'inventory', 'user_activity')

    Returns:
        dict: Schema dictionary in Apache Beam format

    Raises:
        ValueError: If event_type is not recognized
    """
    schema_fields = get_schema(event_type)
    return convert_schema_to_beam_dict(schema_fields)
