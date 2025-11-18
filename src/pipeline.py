"""
Apache Beam pipeline for processing events from Pub/Sub to BigQuery and GCS.

This pipeline:
1. Reads events from Pub/Sub
2. Parses and validates JSON messages
3. Routes events by type (order, inventory, user_activity)
4. Writes to BigQuery tables
5. Writes to GCS in partitioned structure
"""

import argparse
import logging
from datetime import datetime

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io import ReadFromPubSub, WriteToBigQuery, WriteToText, fileio
from apache_beam.io.gcp.bigquery import BigQueryDisposition
from apache_beam import window

from src import config
from src import schemas
from src.transformations import (
    ParsePubSubMessage,
    AddIngestionTimestamp,
    ValidateEvent,
    FormatForBigQuery,
    FormatForGCS,
    get_gcs_path,
    AddGCSPath,
    WriteToPartitionedGCS,
)


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventPipelineOptions(PipelineOptions):
    """
    Custom pipeline options for the event processing pipeline.
    """

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--subscription",
            default=config.SUBSCRIPTION_PATH,
            help="Pub/Sub subscription path",
        )
        parser.add_argument(
            "--dataset",
            default=config.BIGQUERY_DATASET,
            help="BigQuery dataset name",
        )
        parser.add_argument(
            "--bucket",
            default=config.BUCKET_NAME,
            help="GCS bucket name",
        )


def run_pipeline(argv=None):
    """
    Main pipeline execution function.

    Args:
        argv: Command-line arguments
    """
    # Parse arguments
    parser = argparse.ArgumentParser()
    known_args, pipeline_args = parser.parse_known_args(argv)

    # Create pipeline options
    pipeline_options = PipelineOptions(pipeline_args)
    event_options = pipeline_options.view_as(EventPipelineOptions)

    # Validate configuration
    try:
        config.validate_config()
    except ValueError as e:
        logger.error(f"Configuration error: {e}")
        logger.info("Please update config.py with your GCP project settings")
        return

    # Get standard options
    standard_options = pipeline_options.view_as(StandardOptions)

    # Get project from Google Cloud options (standard Beam option)
    from apache_beam.options.pipeline_options import GoogleCloudOptions
    gcp_options = pipeline_options.view_as(GoogleCloudOptions)
    project_id = gcp_options.project or config.PROJECT_ID
    region = gcp_options.region or config.REGION

    # Log pipeline configuration
    logger.info("=" * 60)
    logger.info("Starting Event Processing Pipeline")
    logger.info("=" * 60)
    logger.info(f"Project: {project_id}")
    logger.info(f"Region: {region}")
    logger.info(f"Subscription: {event_options.subscription}")
    logger.info(f"Dataset: {event_options.dataset}")
    logger.info(f"Bucket: {event_options.bucket}")
    logger.info(f"Runner: {standard_options.runner}")
    logger.info("=" * 60)

    # Create and run pipeline
    with beam.Pipeline(options=pipeline_options) as pipeline:

        # Step 1: Read from Pub/Sub
        raw_messages = (
            pipeline
            | "Read from Pub/Sub" >> ReadFromPubSub(
                subscription=event_options.subscription,
                with_attributes=False,
            )
            | "Apply Fixed Window" >> beam.WindowInto(window.FixedWindows(60))  # 60-second windows
        )

        # Step 2: Parse and enrich events
        parsed_events = (
            raw_messages
            | "Parse JSON" >> beam.ParDo(ParsePubSubMessage())
            | "Add Timestamps" >> beam.ParDo(AddIngestionTimestamp())
            | "Validate Events" >> beam.ParDo(ValidateEvent())
        )

        # Step 3: Partition events by type
        partitioned_events = parsed_events | "Partition by Type" >> beam.Partition(
            lambda element, num_partitions: (
                0 if element.get("event_type") == "order"
                else 1 if element.get("event_type") == "inventory"
                else 2 if element.get("event_type") == "user_activity"
                else 0
            ),
            3  # Number of partitions (order, inventory, user_activity)
        )

        # Step 4: Process each event type
        process_event_type(
            partitioned_events[0],
            "order",
            project_id,
            event_options.dataset,
            event_options.bucket,
        )

        process_event_type(
            partitioned_events[1],
            "inventory",
            project_id,
            event_options.dataset,
            event_options.bucket,
        )

        process_event_type(
            partitioned_events[2],
            "user_activity",
            project_id,
            event_options.dataset,
            event_options.bucket,
        )

    logger.info("Pipeline completed successfully")


def process_event_type(events, event_type, project_id, dataset, bucket):
    """
    Process events of a specific type: write to BigQuery and GCS.

    Args:
        events: PCollection of events
        event_type: Type of event (order, inventory, user_activity)
        project_id: GCP project ID
        dataset: BigQuery dataset name
        bucket: GCS bucket name
    """
    # Get table name
    table_name = schemas.get_table_name(event_type)
    table_spec = f"{project_id}:{dataset}.{table_name}"

    # Get schema in Beam format
    schema = schemas.get_beam_schema(event_type)

    # Branch 1: Write to BigQuery
    (
        events
        | f"Format {event_type} for BigQuery" >> beam.ParDo(FormatForBigQuery())
        | f"Write {event_type} to BigQuery" >> WriteToBigQuery(
            table=table_spec,
            schema=schema,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
            method='STREAMING_INSERTS',  # Use streaming inserts instead of batch file loads
        )
    )

    # Branch 2: Write to GCS with partitioned structure
    (
        events
        | f"Format {event_type} for GCS" >> beam.ParDo(FormatForGCS())
        | f"Add GCS Path for {event_type}" >> beam.ParDo(AddGCSPath(event_type))
        | f"Write {event_type} to GCS" >> beam.ParDo(WriteToPartitionedGCS(bucket))
    )

    logger.info(f"Configured processing for {event_type} events")


def main():
    """
    Entry point for the pipeline.
    """
    import sys

    # Check if running with DirectRunner or DataflowRunner
    if "--runner" not in " ".join(sys.argv):
        logger.info("No runner specified. Using DirectRunner (local execution)")
        logger.info("To run on Dataflow, add: --runner DataflowRunner")

    run_pipeline()


if __name__ == "__main__":
    main()
