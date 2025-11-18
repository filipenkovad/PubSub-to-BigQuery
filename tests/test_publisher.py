"""
Test publisher for sending sample events to Pub/Sub.

This script helps test the pipeline by publishing sample events to the Pub/Sub topic.
"""

import argparse
import json
import logging
import time
import random
from datetime import datetime
from google.cloud import pubsub_v1

from src import config


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventPublisher:
    """
    Publishes test events to Pub/Sub topic.
    """

    def __init__(self, project_id, topic_name):
        """
        Initialize the publisher.

        Args:
            project_id: GCP project ID
            topic_name: Pub/Sub topic name
        """
        self.publisher = pubsub_v1.PublisherClient()
        self.topic_path = self.publisher.topic_path(project_id, topic_name)
        logger.info(f"Initialized publisher for topic: {self.topic_path}")

    def publish_event(self, event):
        """
        Publish a single event to Pub/Sub.

        Args:
            event: Event dictionary

        Returns:
            str: Message ID
        """
        try:
            # Convert to JSON and encode
            message_data = json.dumps(event).encode("utf-8")

            # Publish message
            future = self.publisher.publish(self.topic_path, data=message_data)
            message_id = future.result()

            logger.info(
                f"Published {event.get('event_type')} event: {event.get('order_id', event.get('inventory_id', event.get('user_id')))} (Message ID: {message_id})"
            )

            return message_id

        except Exception as e:
            logger.error(f"Error publishing event: {e}")
            raise

    def publish_batch(self, events):
        """
        Publish a batch of events.

        Args:
            events: List of event dictionaries

        Returns:
            list: List of message IDs
        """
        message_ids = []

        for event in events:
            message_id = self.publish_event(event)
            message_ids.append(message_id)

        logger.info(f"Published {len(message_ids)} events")
        return message_ids


def load_sample_events(file_path="sample_events.json"):
    """
    Load sample events from JSON file.

    Args:
        file_path: Path to JSON file

    Returns:
        list: List of event dictionaries
    """
    try:
        with open(file_path, "r") as f:
            events = json.load(f)
        logger.info(f"Loaded {len(events)} sample events from {file_path}")
        return events
    except FileNotFoundError:
        logger.error(f"Sample events file not found: {file_path}")
        return []
    except json.JSONDecodeError as e:
        logger.error(f"Error parsing JSON: {e}")
        return []


def generate_random_event():
    """
    Generate a random event for testing.

    Returns:
        dict: Random event
    """
    event_type = random.choice(["order", "inventory", "user_activity"])
    timestamp = datetime.utcnow().isoformat() + "Z"

    if event_type == "order":
        return {
            "event_type": "order",
            "order_id": f"uuid-{random.randint(1000, 9999)}",
            "customer_id": f"cust-{random.randint(10000, 99999)}",
            "order_date": timestamp,
            "status": random.choice(["pending", "processing", "shipped", "delivered"]),
            "items": [
                {
                    "product_id": f"prod-{random.randint(100, 999)}",
                    "product_name": random.choice(["Laptop", "Mouse", "Keyboard", "Monitor", "Webcam"]),
                    "quantity": random.randint(1, 5),
                    "price": round(random.uniform(10.0, 2000.0), 2),
                }
            ],
            "shipping_address": {
                "street": f"{random.randint(100, 999)} Main St",
                "city": random.choice(["New York", "San Francisco", "Seattle", "Boston", "Austin"]),
                "country": "USA",
            },
            "total_amount": round(random.uniform(50.0, 5000.0), 2),
        }

    elif event_type == "inventory":
        return {
            "event_type": "inventory",
            "inventory_id": f"inv-{random.randint(1000, 9999)}",
            "product_id": f"prod-{random.randint(100, 999)}",
            "warehouse_id": f"wh-{random.choice(['west', 'east', 'central'])}-{random.randint(1, 10):02d}",
            "quantity_change": random.randint(-100, 100),
            "reason": random.choice(["restock", "sale", "return", "damage"]),
            "timestamp": timestamp,
        }

    else:  # user_activity
        return {
            "event_type": "user_activity",
            "user_id": f"user-{random.randint(100, 999)}",
            "activity_type": random.choice(["login", "logout", "view_product", "add_to_cart", "remove_from_cart"]),
            "ip_address": f"{random.randint(1, 255)}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}",
            "user_agent": random.choice([
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
                "Mozilla/5.0 (iPhone; CPU iPhone OS 14_0)",
            ]),
            "timestamp": timestamp,
            "metadata": {
                "session_id": f"sess-{random.randint(100000, 999999)}",
                "platform": random.choice(["web", "mobile", "tablet"]),
            },
        }


def main():
    """
    Main function to run the test publisher.
    """
    parser = argparse.ArgumentParser(description="Publish test events to Pub/Sub")
    parser.add_argument(
        "--count",
        type=int,
        default=10,
        help="Number of events to publish (default: 10)",
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Publish events continuously",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=5,
        help="Interval between events in continuous mode (seconds, default: 5)",
    )
    parser.add_argument(
        "--use-samples",
        action="store_true",
        help="Use sample events from sample_events.json",
    )
    parser.add_argument(
        "--project",
        default=config.PROJECT_ID,
        help="GCP Project ID",
    )
    parser.add_argument(
        "--topic",
        default=config.PUBSUB_TOPIC,
        help="Pub/Sub topic name",
    )

    args = parser.parse_args()

    # Validate configuration
    if args.project == "your-project-id":
        logger.error("Please update config.py with your GCP project ID")
        return

    # Create publisher
    logger.info("=" * 60)
    logger.info("Test Event Publisher")
    logger.info("=" * 60)
    logger.info(f"Project: {args.project}")
    logger.info(f"Topic: {args.topic}")
    logger.info(f"Mode: {'Continuous' if args.continuous else f'Batch ({args.count} events)'}")
    logger.info("=" * 60)

    publisher = EventPublisher(args.project, args.topic)

    # Publish events
    try:
        if args.use_samples:
            # Use sample events
            events = load_sample_events()
            if not events:
                logger.error("No sample events found")
                return

            publisher.publish_batch(events)

        elif args.continuous:
            # Continuous mode
            logger.info(f"Publishing events every {args.interval} seconds (Press Ctrl+C to stop)...")
            count = 0

            while True:
                event = generate_random_event()
                publisher.publish_event(event)
                count += 1
                logger.info(f"Published {count} events")
                time.sleep(args.interval)

        else:
            # Batch mode with random events
            logger.info(f"Publishing {args.count} random events...")
            for i in range(args.count):
                event = generate_random_event()
                publisher.publish_event(event)
                time.sleep(0.5)  # Small delay to avoid rate limiting

            logger.info(f"Successfully published {args.count} events")

    except KeyboardInterrupt:
        logger.info("\nStopped by user")
    except Exception as e:
        logger.error(f"Error: {e}")
        raise

    logger.info("=" * 60)
    logger.info("Publisher completed")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
