# 🏗️ System Architecture

## Overview

This document provides a detailed technical overview of the Weather Data Pipeline architecture, design decisions, and implementation details.

---

## Architecture Layers

### 1. Data Ingestion Layer

**Components**:
- `scripts/extract.py` - API client
- OpenWeatherMap REST API
- Rate limiting and retry logic

**Design Decisions**:
- **Why REST API?** Simple, widely supported, easy to test
- **Why JSON storage?** Human-readable, preserves original structure for audit
- **Why timestamped files?** Enables historical reconstruction and debugging

**Data Flow**:
```
OpenWeatherMap API
    ↓ HTTP GET
extract.py (Python requests)
    ↓ JSON serialization
data/raw/weather_raw_YYYYMMDD_HHMMSS.json
```

---

### 2. Data Processing Layer

**Components**:
- `scripts/transform_fixed.py` - PySpark transformation
- Apache Spark engine
- Parquet file format

**Design Decisions**:
- **Why PySpark?** Scalable, industry-standard, handles large datasets
- **Why Parquet?** Columnar storage, compression, schema enforcement
- **Why separate cities/weather?** Star schema normalization

**Transformations Applied**:
1. **Schema Validation**: Enforce expected structure
2. **Data Flattening**: Nested JSON → flat columns
3. **Type Conversion**: Unix timestamps → datetime
4. **Deduplication**: Remove duplicate records
5. **Quality Checks**: NULL validation

**Data Flow**:
```
Raw JSON
    ↓ Spark read.json()
PySpark DataFrame (in-memory)
    ↓ Transformations (lazy)
    ↓ Actions trigger execution
Parquet files (cities + weather)
```

---

### 3. Data Warehouse Layer

**Components**:
- PostgreSQL 12+
- Star schema design
- `scripts/load.py` - Data loader

**Schema Design**:

```
┌─────────────────┐
│  dim_cities     │
│  (Dimension)    │
├─────────────────┤
│ city_id PK      │◄─────┐
│ city_name       │      │
│ country         │      │
│ latitude        │      │
│ longitude       │      │
│ timezone        │      │
│ created_at      │      │
└─────────────────┘      │
                         │
                         │ Foreign Key
                         │
┌──────────────────────┐ │
│  fact_weather        │ │
│  (Fact Table)        │ │
├──────────────────────┤ │
│ weather_id PK        │ │
│ city_id FK           │─┘
│ timestamp            │
│ temperature          │
│ feels_like           │
│ temp_min             │
│ temp_max             │
│ pressure             │
│ humidity             │
│ wind_speed           │
│ wind_deg             │
│ clouds               │
│ weather_main         │
│ weather_description  │
│ sunrise              │
│ sunset               │
│ extracted_at         │
└──────────────────────┘

┌──────────────────────┐
│  agg_daily_weather   │
│  (Aggregation)       │
├──────────────────────┤
│ agg_id PK            │
│ city_id FK           │
│ date                 │
│ avg_temperature      │
│ max_temperature      │
│ min_temperature      │
│ avg_humidity         │
│ avg_wind_speed       │
│ most_common_weather  │
└──────────────────────┘

┌─────────────────┐
│  pipeline_log   │
│  (Monitoring)   │
├─────────────────┤
│ log_id PK       │
│ pipeline_name   │
│ execution_time  │
│ status          │
│ records_loaded  │
│ error_message   │
└─────────────────┘
```

**Design Decisions**:
- **Star Schema**: Optimized for analytical queries
- **Surrogate Keys**: city_id as integer for performance
- **Unique Constraints**: Prevent duplicates (city_name+country, city_id+timestamp)
- **Indexes**: Speed up common queries (timestamp, city_id)
- **Aggregation Table**: Pre-computed metrics for dashboard performance

---

### 4. Presentation Layer

**Components**:
- `dashboard/app.py` - Plotly Dash application
- Web browser interface
- Real-time data refresh

**Design Decisions**:
- **Why Dash?** Python-native, reactive, production-ready
- **Why Plotly?** Interactive charts, professional appearance
- **Why callbacks?** Reactive updates without full page reload

**Architecture**:
```
Browser (Client)
    ↓ HTTP
Dash Server (Flask)
    ↓ SQL queries
PostgreSQL
    ↓ Results
Plotly Charts
    ↓ Render
Browser Display
```

---

## Data Flow Diagram

```
┌──────────────────────────────────────────────────────────────┐
│                      EXTRACTION PHASE                         │
│                                                               │
│  OpenWeatherMap API                                          │
│         ↓                                                     │
│  HTTP GET requests (per city)                                │
│         ↓                                                     │
│  JSON response parsing                                       │
│         ↓                                                     │
│  File: data/raw/weather_raw_TIMESTAMP.json                   │
└──────────────────────────────────────────────────────────────┘
                           ↓
┌──────────────────────────────────────────────────────────────┐
│                    TRANSFORMATION PHASE                       │
│                                                               │
│  Spark read JSON                                             │
│         ↓                                                     │
│  Schema validation                                           │
│         ↓                                                     │
│  Flatten nested structures                                   │
│         ↓                                                     │
│  Type conversions (Unix → datetime)                          │
│         ↓                                                     │
│  Split into dim_cities & fact_weather                        │
│         ↓                                                     │
│  Write Parquet files                                         │
│         ↓                                                     │
│  Files: cities_TIMESTAMP.parquet, weather_TIMESTAMP.parquet  │
└──────────────────────────────────────────────────────────────┘
                           ↓
┌──────────────────────────────────────────────────────────────┐
│                       LOAD PHASE                              │
│                                                               │
│  Read Parquet files                                          │
│         ↓                                                     │
│  UPSERT dim_cities (city_name + country unique)             │
│         ↓                                                     │
│  Get city_id mapping                                         │
│         ↓                                                     │
│  INSERT fact_weather (city_id + timestamp unique)            │
│         ↓                                                     │
│  Log execution to pipeline_log                               │
│         ↓                                                     │
│  PostgreSQL Data Warehouse                                   │
└──────────────────────────────────────────────────────────────┘
                           ↓
┌──────────────────────────────────────────────────────────────┐
│                    PRESENTATION PHASE                         │
│                                                               │
│  Dashboard queries PostgreSQL                                │
│         ↓                                                     │
│  Generate Plotly visualizations                              │
│         ↓                                                     │
│  Render in web browser                                       │
│         ↓                                                     │
│  Auto-refresh every 5 minutes                                │
└──────────────────────────────────────────────────────────────┘
```

---

## Component Interactions

### Extract → Transform
- **Interface**: File system (JSON files)
- **Protocol**: Local file I/O
- **Contract**: JSON array of weather objects

### Transform → Load
- **Interface**: File system (Parquet files)
- **Protocol**: Local file I/O
- **Contract**: Structured Parquet with defined schema

### Load → Database
- **Interface**: PostgreSQL protocol
- **Protocol**: TCP/IP (psycopg2)
- **Contract**: SQL INSERT/UPDATE statements

### Database → Dashboard
- **Interface**: PostgreSQL protocol
- **Protocol**: TCP/IP (SQLAlchemy/psycopg2)
- **Contract**: SQL SELECT queries

---

## Scalability Considerations

### Current Capacity
- **Cities**: 5-50 (tested)
- **Frequency**: Daily updates
- **Data Volume**: ~1KB per city per reading
- **Retention**: Unlimited (constrained by disk)

### Scaling Strategies

#### Vertical Scaling (Single Machine)
- Increase PostgreSQL memory (`shared_buffers`)
- Add database indexes
- Partition tables by date
- Increase Spark memory (`spark.driver.memory`)

#### Horizontal Scaling (Distributed)
- **PySpark**: Deploy on cluster (YARN, Mesos, Kubernetes)
- **Database**: PostgreSQL replication, read replicas
- **API**: Implement connection pooling, rate limiting
- **Dashboard**: Load balancer with multiple instances

### Performance Optimization

**Current Performance** (5 cities):
- Extract: ~5 seconds
- Transform: ~30 seconds
- Load: ~5 seconds
- **Total**: ~40 seconds

**Optimizations Applied**:
1. Batch INSERT with `execute_values()`
2. UPSERT to avoid duplicate checks
3. Parquet compression
4. Database indexes
5. Spark shuffle partitions tuned

**Future Optimizations**:
1. Caching layer (Redis)
2. Incremental processing
3. Materialized views
4. Query result caching
5. CDN for dashboard assets

---

## Security Architecture

### Current Implementation

**Environment Variables**:
- API keys in `.env` (not committed)
- Database credentials in `.env`
- `.gitignore` prevents leaks

**Database Security**:
- Dedicated user (`weather_user`)
- Limited privileges (no DROP, ALTER)
- Password authentication

**API Security**:
- API key authentication
- Rate limiting compliance

### Production Recommendations

1. **Secret Management**: Use HashiCorp Vault, AWS Secrets Manager
2. **Database**: SSL/TLS connections, certificate validation
3. **API**: OAuth 2.0 for enhanced security
4. **Dashboard**: Add authentication (Dash Enterprise, custom auth)
5. **Network**: Firewall rules, VPN access
6. **Audit**: Log all database modifications

---

## Error Handling & Recovery

### Error Categories

#### 1. Transient Errors
- Network timeouts
- Temporary API unavailability
- Database connection drops

**Strategy**: Retry with exponential backoff

#### 2. Permanent Errors
- Invalid API key
- Schema mismatch
- Disk full

**Strategy**: Log, alert, manual intervention

#### 3. Data Quality Errors
- NULL values
- Out-of-range temperatures
- Missing cities

**Strategy**: Log warnings, skip records, continue

### Recovery Mechanisms

**Idempotency**:
- UPSERT operations prevent duplicates
- Timestamped files enable reprocessing
- Transaction rollback on errors

**Logging**:
- All operations logged with timestamps
- Error messages captured
- Execution status tracked in database

**Monitoring**:
- Health check script validates system state
- Email notifications on failure
- Log aggregation for analysis

---

## Technology Choices Rationale

### Why Python?
✅ Rich data science ecosystem  
✅ PySpark native support  
✅ Easy to learn and maintain  
✅ Excellent library support  

### Why PySpark over Pandas?
✅ Scalability (TB+ data)  
✅ Lazy evaluation  
✅ Industry standard  
✅ Cluster deployment ready  

### Why PostgreSQL over MySQL?
✅ Better JSON support  
✅ Window functions  
✅ Mature replication  
✅ Open source license  

### Why Dash over Streamlit?
✅ More customizable  
✅ Production-ready  
✅ Better for complex apps  
✅ Plotly integration  

---

## Future Architecture Enhancements

### Microservices Architecture
```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   Extract    │────▶│  Transform   │────▶│     Load     │
│   Service    │     │   Service    │     │   Service    │
└──────────────┘     └──────────────┘     └──────────────┘
       │                    │                     │
       └────────────────────┴─────────────────────┘
                            │
                    ┌───────▼────────┐
                    │  Message Queue │
                    │  (RabbitMQ)    │
                    └────────────────┘
```

### Event-Driven Architecture
- Kafka for event streaming
- Real-time processing
- Event sourcing for audit trail

### Cloud-Native Deployment
- Docker containers
- Kubernetes orchestration
- Auto-scaling based on load
- Cloud storage (S3, Azure Blob)
- Managed databases (RDS, Cloud SQL)

---

## Conclusion

This architecture balances:
- **Simplicity**: Easy to understand and modify
- **Scalability**: Can grow with requirements
- **Maintainability**: Clear separation of concerns
- **Production-readiness**: Error handling, logging, monitoring

The modular design allows each component to be enhanced or replaced independently without affecting others.