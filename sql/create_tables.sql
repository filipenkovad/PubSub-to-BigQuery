-- BigQuery DDL Statements for Event Data Tables
-- Replace YOUR_PROJECT_ID with your actual GCP project ID

-- ============================================
-- Table 1: Orders
-- ============================================
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.event_data.orders` (
  event_type STRING NOT NULL OPTIONS(description="Type of event (order)"),
  order_id STRING NOT NULL OPTIONS(description="Unique order identifier"),
  customer_id STRING NOT NULL OPTIONS(description="Customer identifier"),
  order_date TIMESTAMP NOT NULL OPTIONS(description="Order timestamp"),
  status STRING NOT NULL OPTIONS(description="Order status (pending, processing, shipped, delivered)"),
  items ARRAY<STRUCT<
    product_id STRING,
    product_name STRING,
    quantity INT64,
    price FLOAT64
  >> OPTIONS(description="Array of order items"),
  shipping_address STRUCT<
    street STRING,
    city STRING,
    country STRING
  > NOT NULL OPTIONS(description="Shipping address details"),
  total_amount FLOAT64 NOT NULL OPTIONS(description="Total order amount"),
  ingestion_timestamp TIMESTAMP NOT NULL OPTIONS(description="Pipeline ingestion timestamp"),
  partition_date DATE NOT NULL OPTIONS(description="Partition date for table partitioning")
)
PARTITION BY partition_date
CLUSTER BY order_id, customer_id
OPTIONS(
  description="Order events from e-commerce platform",
  labels=[("source", "pubsub"), ("pipeline", "dataflow")]
);


-- ============================================
-- Table 2: Inventory
-- ============================================
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.event_data.inventory` (
  event_type STRING NOT NULL OPTIONS(description="Type of event (inventory)"),
  inventory_id STRING NOT NULL OPTIONS(description="Unique inventory event identifier"),
  product_id STRING NOT NULL OPTIONS(description="Product identifier"),
  warehouse_id STRING NOT NULL OPTIONS(description="Warehouse identifier"),
  quantity_change INT64 NOT NULL OPTIONS(description="Change in quantity (-100 to 100)"),
  reason STRING NOT NULL OPTIONS(description="Reason for inventory change"),
  timestamp TIMESTAMP NOT NULL OPTIONS(description="Event timestamp"),
  ingestion_timestamp TIMESTAMP NOT NULL OPTIONS(description="Pipeline ingestion timestamp"),
  partition_date DATE NOT NULL OPTIONS(description="Partition date for table partitioning")
)
PARTITION BY partition_date
CLUSTER BY product_id, warehouse_id
OPTIONS(
  description="Inventory change events from warehouse system",
  labels=[("source", "pubsub"), ("pipeline", "dataflow")]
);


-- ============================================
-- Table 3: User Activity
-- ============================================
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.event_data.user_activity` (
  event_type STRING NOT NULL OPTIONS(description="Type of event (user_activity)"),
  user_id STRING NOT NULL OPTIONS(description="User identifier"),
  activity_type STRING NOT NULL OPTIONS(description="Type of user activity"),
  ip_address STRING OPTIONS(description="User IP address"),
  user_agent STRING OPTIONS(description="User agent string"),
  timestamp TIMESTAMP NOT NULL OPTIONS(description="Event timestamp"),
  metadata STRUCT<
    session_id STRING,
    platform STRING
  > OPTIONS(description="Additional metadata"),
  ingestion_timestamp TIMESTAMP NOT NULL OPTIONS(description="Pipeline ingestion timestamp"),
  partition_date DATE NOT NULL OPTIONS(description="Partition date for table partitioning")
)
PARTITION BY partition_date
CLUSTER BY user_id, activity_type
OPTIONS(
  description="User activity events from web/mobile applications",
  labels=[("source", "pubsub"), ("pipeline", "dataflow")]
);


-- ============================================
-- Verification Queries
-- ============================================

-- Count records in each table
-- SELECT 'orders' as table_name, COUNT(*) as count FROM `YOUR_PROJECT_ID.event_data.orders`
-- UNION ALL
-- SELECT 'inventory', COUNT(*) FROM `YOUR_PROJECT_ID.event_data.inventory`
-- UNION ALL
-- SELECT 'user_activity', COUNT(*) FROM `YOUR_PROJECT_ID.event_data.user_activity`;

-- Sample data from each table
-- SELECT * FROM `YOUR_PROJECT_ID.event_data.orders` LIMIT 10;
-- SELECT * FROM `YOUR_PROJECT_ID.event_data.inventory` LIMIT 10;
-- SELECT * FROM `YOUR_PROJECT_ID.event_data.user_activity` LIMIT 10;
