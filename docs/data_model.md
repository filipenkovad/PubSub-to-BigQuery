# Data Model Documentation

## Overview

This document describes the data model design for the event processing pipeline. The system processes three types of events: **Order Events**, **Inventory Events**, and **User Activity Events**.

---

## Architecture Diagram

```
┌─────────────────┐
│  Event Sources  │
│  (Applications) │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   Pub/Sub Topic │
│ backend-events  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Dataflow       │
│  Pipeline       │
│  (Apache Beam)  │
└────┬───────┬────┘
     │       │
     ▼       ▼
┌─────────┐ ┌─────────┐
│BigQuery │ │  GCS    │
│ Tables  │ │ Buckets │
└─────────┘ └─────────┘
```

---

## BigQuery Data Model

### Design Principles

1. **Separate Tables by Event Type**: Each event type has its own table for better query performance and schema management
2. **Date Partitioning**: All tables are partitioned by `partition_date` for cost optimization
3. **Clustering**: Tables are clustered on frequently queried fields
4. **Nested Structures**: Use STRUCT and ARRAY types for nested data (items, addresses, metadata)
5. **Audit Fields**: Include `ingestion_timestamp` and `partition_date` for tracking and partitioning

---

## Table Schemas

### 1. Orders Table

**Purpose**: Store e-commerce order transactions

**Table Name**: `event_data.orders`

**Partitioning**: By `partition_date` (DATE)

**Clustering**: By `order_id`, `customer_id`

| Field Name | Data Type | Mode | Description |
|------------|-----------|------|-------------|
| event_type | STRING | REQUIRED | Always "order" |
| order_id | STRING | REQUIRED | Unique order identifier |
| customer_id | STRING | REQUIRED | Customer identifier |
| order_date | TIMESTAMP | REQUIRED | Order timestamp |
| status | STRING | REQUIRED | Order status (pending, processing, shipped, delivered) |
| items | ARRAY\<STRUCT\> | REQUIRED | Array of order items |
| ├─ product_id | STRING | REQUIRED | Product identifier |
| ├─ product_name | STRING | NULLABLE | Product name |
| ├─ quantity | INTEGER | REQUIRED | Quantity ordered |
| └─ price | FLOAT | REQUIRED | Unit price |
| shipping_address | STRUCT | REQUIRED | Shipping address details |
| ├─ street | STRING | NULLABLE | Street address |
| ├─ city | STRING | NULLABLE | City |
| └─ country | STRING | NULLABLE | Country |
| total_amount | FLOAT | REQUIRED | Total order amount |
| ingestion_timestamp | TIMESTAMP | REQUIRED | Pipeline ingestion time |
| partition_date | DATE | REQUIRED | Partition key (date of ingestion) |

**Key Relationships**:
- `customer_id` → Links to customer dimension
- `items.product_id` → Links to product catalog
- Related to inventory changes via `items.product_id`


---

### 2. Inventory Table

**Purpose**: Track warehouse inventory changes

**Table Name**: `event_data.inventory`

**Partitioning**: By `partition_date` (DATE)

**Clustering**: By `product_id`, `warehouse_id`

| Field Name | Data Type | Mode | Description |
|------------|-----------|------|-------------|
| event_type | STRING | REQUIRED | Always "inventory" |
| inventory_id | STRING | REQUIRED | Unique inventory event identifier |
| product_id | STRING | REQUIRED | Product identifier |
| warehouse_id | STRING | REQUIRED | Warehouse identifier |
| quantity_change | INTEGER | REQUIRED | Change in quantity (-100 to 100) |
| reason | STRING | REQUIRED | Reason (restock, sale, return, damage) |
| timestamp | TIMESTAMP | REQUIRED | Event timestamp |
| ingestion_timestamp | TIMESTAMP | REQUIRED | Pipeline ingestion time |
| partition_date | DATE | REQUIRED | Partition key (date of ingestion) |

**Key Relationships**:
- `product_id` → Links to product catalog
- `warehouse_id` → Links to warehouse dimension
- Related to orders via `product_id`

---

### 3. User Activity Table

**Purpose**: Track user behavior and interactions

**Table Name**: `event_data.user_activity`

**Partitioning**: By `partition_date` (DATE)

**Clustering**: By `user_id`, `activity_type`

| Field Name | Data Type | Mode | Description |
|------------|-----------|------|-------------|
| event_type | STRING | REQUIRED | Always "user_activity" |
| user_id | STRING | REQUIRED | User identifier |
| activity_type | STRING | REQUIRED | Type of activity (login, logout, view_product, add_to_cart, etc.) |
| ip_address | STRING | NULLABLE | User IP address |
| user_agent | STRING | NULLABLE | User agent string |
| timestamp | TIMESTAMP | REQUIRED | Event timestamp |
| metadata | STRUCT | NULLABLE | Additional metadata |
| ├─ session_id | STRING | NULLABLE | Session identifier |
| └─ platform | STRING | NULLABLE | Platform (web, mobile, tablet) |
| ingestion_timestamp | TIMESTAMP | REQUIRED | Pipeline ingestion time |
| partition_date | DATE | REQUIRED | Partition key (date of ingestion) |

**Key Relationships**:
- `user_id` → Links to user/customer dimension
- `metadata.session_id` → Groups activities by session

---

## GCS Data Model

### Storage Structure

Events are stored in GCS with a hierarchical partitioning structure:

```
gs://bucket-name/output/
├── order/
│   └── 2025/
│       └── 02/
│           └── 13/
│               └── 09/
│                   └── order_20250213090523001.json
├── inventory/
│   └── 2025/
│       └── 02/
│           └── 13/
│               └── 09/
│                   └── inventory_20250213090523001.json
└── user_activity/
    └── 2025/
        └── 02/
            └── 13/
                └── 09/
                    └── user_activity_20250213090523001.json
```

**Partitioning Pattern:**
```
output/{event_type}/{YYYY}/{MM}/{DD}/{HH}/{mm}/{event_type}_{YYYYMMDDHHmmss}{milliseconds}.json
```

**Example Breakdown:**
- `output/order/` - Event type folder
- `2025/02/13/` - Date partition (year/month/day)
- `09/` - Hour partition
- `order_20250213090523001.json` - Timestamped filename with milliseconds

**Benefits**:
- Easy data retention management (delete old partitions)
- Efficient data lake queries
- Historical data archival
- Backup and recovery

---

## Design Decisions

### 1. Partitioning Strategy

**Decision**: Partition by `partition_date` (ingestion date)

**Rationale**:
- Cost optimization (scan only relevant partitions)
- Data lifecycle management (easy deletion of old data)
- Query performance improvement

**Alternative Considered**: Partition by event timestamp
- **Rejected**: Late-arriving data would cause partition updates

### 2. Nested vs. Flat Schema

**Decision**: Use STRUCT and ARRAY for nested data

**Rationale**:
- Preserves data relationships (items within orders)
- More efficient storage

**Trade-off**: Slightly more complex queries for nested fields

### 3. Separate Tables vs. Single Table

**Decision**: Separate tables for each event type

**Rationale**:
- Different query patterns per event type
- Independent schema evolution
- Better performance (no filtering on event_type)
- Clearer data ownership

**Alternative Considered**: Single events table with event_type column
- **Rejected**: Worse query performance, complex schema management

### 4. Clustering Fields

**Decision**: Cluster on most commonly filtered fields

**Tables**:
- Orders: `order_id`, `customer_id`
- Inventory: `product_id`, `warehouse_id`
- User Activity: `user_id`, `activity_type`

**Rationale**: Improve query performance for common filters

### 5. Timestamp Fields

**Decision**: Store both event timestamp and ingestion timestamp

**Rationale**:
- Event timestamp: When event occurred (business time)
- Ingestion timestamp: When event was processed (system time)
- Enables late-arrival analysis and data quality monitoring

---

## Data Quality Considerations

### Validation Rules

1. **Required Fields**: All REQUIRED fields must be present
2. **Data Types**: Ensure proper type conversion (string, integer, float)
3. **Value Ranges**:
   - quantity_change: -100 to 100
   - status: enum(pending, processing, shipped, delivered)
   - activity_type: predefined list
4. **Referential Integrity**: product_id should exist in catalog

### Error Handling

- Invalid events logged but not stored
- Monitoring and alerting on validation failures

---

## Conclusion

This data model provides:
- ✅ Scalable architecture for real-time event processing
- ✅ Optimized query performance with partitioning and clustering
- ✅ Flexible schema with nested structures
- ✅ Clear separation of concerns with dedicated tables
- ✅ Cost-effective storage strategy
- ✅ Foundation for advanced analytics
