# 🌤️ Weather Data Pipeline

> A complete end-to-end data engineering project that extracts weather data from APIs, processes it with PySpark, stores it in PostgreSQL, and visualizes it through an interactive dashboard.

![Python](https://img.shields.io/badge/Python-3.8+-blue.svg)
![PySpark](https://img.shields.io/badge/PySpark-3.5.0-orange.svg)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-12+-316192.svg)
![Dash](https://img.shields.io/badge/Dash-2.14+-00D4FF.svg)
![License](https://img.shields.io/badge/License-MIT-green.svg)

## 📋 Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Pipeline Components](#pipeline-components)
- [Dashboard](#dashboard)
- [Scheduling](#scheduling)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)
- [Future Enhancements](#future-enhancements)
- [Contributing](#contributing)
- [License](#license)

---

## 🎯 Overview

This project demonstrates a production-ready ETL (Extract, Transform, Load) pipeline that:

1. **Extracts** weather data from the OpenWeatherMap API
2. **Transforms** raw JSON data using Apache Spark/PySpark
3. **Loads** processed data into a PostgreSQL data warehouse
4. **Visualizes** insights through an interactive Plotly Dash dashboard
5. **Automates** daily execution with scheduling
6. **Monitors** pipeline health and data quality

**Perfect for:** Data engineering portfolio, learning ETL concepts, building scalable data pipelines

---

## ✨ Features

### Core Functionality
- ☁️ Real-time weather data extraction from multiple cities
- ⚡ Distributed data processing with PySpark
- 🗄️ Star schema data warehouse design
- 📊 Interactive web-based dashboard
- 🤖 Automated daily pipeline execution
- 📧 Email notifications (optional)
- 🔍 Data quality checks and validation
- 📝 Comprehensive logging and monitoring

### Technical Highlights
- **Scalable Architecture**: Handles growth from 5 to 500+ cities
- **Idempotent Operations**: Safe to re-run without duplicates
- **Error Recovery**: Graceful handling of API failures
- **Data Lineage**: Complete audit trail in logs
- **Production Ready**: Includes scheduling, monitoring, and alerts

---

## 🏗️ Architecture

```
┌─────────────────┐
│ OpenWeatherMap  │
│      API        │
└────────┬────────┘
         │
         │ Extract (Python)
         │
    ┌────▼─────┐
    │   Raw    │
    │  JSON    │
    │  Files   │
    └────┬─────┘
         │
         │ Transform (PySpark)
         │
    ┌────▼─────┐
    │ Parquet  │
    │  Files   │
    └────┬─────┘
         │
         │ Load (psycopg2)
         │
    ┌────▼──────────┐         ┌──────────────┐
    │  PostgreSQL   │◄────────│  Dashboard   │
    │ Data Warehouse│         │  (Dash/Plot) │
    └───────────────┘         └──────────────┘
         │
         │
    ┌────▼─────┐
    │ Pipeline │
    │   Logs   │
    └──────────┘
```

### Data Flow
1. **Extraction Layer**: Fetches data from OpenWeatherMap API
2. **Staging Layer**: Stores raw JSON in `data/raw/`
3. **Processing Layer**: PySpark transforms and validates data
4. **Storage Layer**: Parquet files in `data/processed/`
5. **Warehouse Layer**: PostgreSQL with star schema
6. **Presentation Layer**: Interactive Dash dashboard

---

## 🛠️ Tech Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Language** | Python 3.8+ | Core programming language |
| **Data Processing** | Apache Spark/PySpark 3.5 | Distributed data transformation |
| **Database** | PostgreSQL 12+ | Data warehouse |
| **API** | OpenWeatherMap API | Weather data source |
| **Visualization** | Plotly Dash 2.14 | Interactive dashboard |
| **Scheduling** | Python schedule / Cron | Automation |
| **Environment** | python-dotenv | Configuration management |

### Python Libraries
```
requests==2.31.0          # API calls
pandas==2.1.4             # Data manipulation
pyspark==3.5.0            # Data processing
psycopg2-binary==2.9.9    # PostgreSQL connector
sqlalchemy==2.0.23        # Database ORM
python-dotenv==1.0.0      # Environment variables
schedule==1.2.0           # Job scheduling
plotly==5.18.0            # Visualization
dash==2.14.2              # Dashboard framework
```

---

## 📦 Prerequisites

### System Requirements
- **OS**: Linux (tested on Ubuntu 20.04+), macOS, or Windows WSL
- **Python**: 3.8 or higher
- **PostgreSQL**: 12 or higher
- **Memory**: Minimum 4GB RAM
- **Storage**: 1GB free space

### Software Installation

#### 1. Python 3.8+
```bash
# Ubuntu/Debian
sudo apt update
sudo apt install python3.8 python3-pip python3-venv

# macOS
brew install python@3.8

# Verify
python3 --version
```

#### 2. PostgreSQL
```bash
# Ubuntu/Debian
sudo apt install postgresql postgresql-contrib pgadmin4

# macOS
brew install postgresql
brew services start postgresql

# Verify
psql --version
```

#### 3. Java (for PySpark)
```bash
# Ubuntu/Debian
sudo apt install openjdk-11-jdk

# macOS
brew install openjdk@11

# Set JAVA_HOME
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

#### 4. OpenWeatherMap API Key
1. Sign up at [OpenWeatherMap](https://openweathermap.org/api)
2. Navigate to API Keys section
3. Generate a new API key
4. Wait 10-15 minutes for activation

---

## 🚀 Installation

### Step 1: Clone Repository
```bash
git clone https://github.com/yourusername/weather-data-pipeline.git
cd weather-data-pipeline
```

### Step 2: Create Virtual Environment
```bash
# Create virtual environment
python3 -m venv myenv

# Activate it
source myenv/bin/activate  # Linux/macOS
# OR
myenv\Scripts\activate     # Windows
```

### Step 3: Install Dependencies
```bash
pip install -r requirements.txt
```

### Step 4: Setup PostgreSQL Database
```bash
# Switch to postgres user
sudo -i -u postgres

# Create database and user
psql
```

In PostgreSQL shell:
```sql
CREATE DATABASE weather_db;
CREATE USER weather_user WITH PASSWORD 'weather_pass_2024';
GRANT ALL PRIVILEGES ON DATABASE weather_db TO weather_user;
\c weather_db
GRANT ALL ON SCHEMA public TO weather_user;
\q
```

### Step 5: Create Database Schema
```bash
# Exit postgres user
exit

# Run schema creation
psql -U weather_user -d weather_db -h localhost -f sql/create_tables.sql
```

### Step 6: Configure Environment Variables
```bash
# Copy example configuration
cp config/.env.example config/.env

# Edit with your credentials
nano config/.env
```

Update the following:
```bash
OPENWEATHER_API_KEY=your_api_key_here
CITIES=New York,London,Tokyo,Mumbai,Paris

DB_HOST=localhost
DB_PORT=5432
DB_NAME=weather_db
DB_USER=weather_user
DB_PASSWORD=weather_pass_2024
```

### Step 7: Test Installation
```bash
# Test database connection
python scripts/test_db.py

# Expected output: ✅ Database connection successful!
```

---

## ⚙️ Configuration

### Environment Variables

Create `config/.env` with the following:

```bash
# ============================================
# API Configuration
# ============================================
OPENWEATHER_API_KEY=your_actual_api_key_here
CITIES=New York,London,Tokyo,Mumbai,Paris,Berlin,Sydney

# ============================================
# Database Configuration
# ============================================
DB_HOST=localhost
DB_PORT=5432
DB_NAME=weather_db
DB_USER=weather_user
DB_PASSWORD=weather_pass_2024

# ============================================
# Data Paths
# ============================================
RAW_DATA_PATH=./data/raw
PROCESSED_DATA_PATH=./data/processed
LOG_PATH=./data/logs

# ============================================
# Email Notifications (Optional)
# ============================================
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SENDER_EMAIL=your_email@gmail.com
SENDER_PASSWORD=your_app_password
RECIPIENT_EMAIL=recipient@example.com
```

### Adding More Cities

Edit the `CITIES` variable in `config/.env`:
```bash
CITIES=New York,London,Tokyo,Mumbai,Paris,Berlin,Sydney,Toronto,Dubai
```

Supports any city name recognized by OpenWeatherMap API.

---

## 🎮 Usage

### Quick Start

Run the complete ETL pipeline:
```bash
python scripts/pipeline.py
```

This executes:
1. ✅ Extract weather data from API
2. ✅ Transform with PySpark
3. ✅ Load into PostgreSQL

### Individual Components

#### Extract Only
```bash
python scripts/extract.py
```

#### Transform Only
```bash
python scripts/transform_fixed.py
```

#### Load Only
```bash
python scripts/load.py
```

### Launch Dashboard
```bash
python dashboard/app.py
```
Open browser: `http://localhost:8050`

### Health Check
```bash
python scripts/health_check.py
```

### View Logs
```bash
# View latest pipeline log
tail -f data/logs/pipeline_*.log

# View all logs
ls -lh data/logs/
```

---

## 📁 Project Structure

```
weather-data-pipeline/
│
├── config/
│   ├── .env                    # Environment variables (DO NOT COMMIT)
│   └── .env.example            # Example configuration
│
├── data/
│   ├── raw/                    # Raw JSON data from API
│   ├── processed/              # Transformed Parquet files
│   └── logs/                   # Pipeline execution logs
│
├── scripts/
│   ├── extract.py              # API data extraction
│   ├── transform_fixed.py      # PySpark transformation
│   ├── load.py                 # PostgreSQL loading
│   ├── pipeline.py             # Complete ETL orchestrator
│   ├── scheduler.py            # Automated scheduling
│   ├── health_check.py         # Pipeline monitoring
│   ├── test_db.py              # Database connection test
│   ├── notifications.py        # Email alerts
│   └── explore_data.py         # Data exploration utility
│
├── sql/
│   └── create_tables.sql       # Database schema
│
├── dashboard/
│   ├── app.py                  # Interactive Dash dashboard
│   └── simple_dashboard.py     # Static HTML reports
│
├── requirements.txt            # Python dependencies
├── setup_cron.sh              # Cron setup script
├── README.md                   # This file
├── ARCHITECTURE.md             # Detailed architecture docs
└── .gitignore                 # Git ignore rules
```

---

## 🔧 Pipeline Components

### 1. Extract (`scripts/extract.py`)

**Purpose**: Fetch real-time weather data from OpenWeatherMap API

**Features**:
- Multi-city data collection
- Automatic retry on failure
- Rate limiting compliance
- JSON storage with timestamps

**Usage**:
```bash
python scripts/extract.py
```

**Output**: `data/raw/weather_raw_YYYYMMDD_HHMMSS.json`

---

### 2. Transform (`scripts/transform_fixed.py`)

**Purpose**: Clean and structure raw JSON data using PySpark

**Features**:
- Schema validation
- Nested JSON flattening
- Timestamp conversion
- Data quality checks
- Parquet optimization

**Key Transformations**:
- Extract city dimension data
- Flatten weather arrays
- Convert Unix timestamps
- Handle missing values

**Usage**:
```bash
python scripts/transform_fixed.py
```

**Output**: 
- `data/processed/cities_YYYYMMDD_HHMMSS.parquet`
- `data/processed/weather_YYYYMMDD_HHMMSS.parquet`

---

### 3. Load (`scripts/load.py`)

**Purpose**: Insert transformed data into PostgreSQL

**Features**:
- UPSERT operations (insert or update)
- Foreign key management
- Transaction handling
- Duplicate prevention
- Execution logging

**Database Operations**:
```sql
-- Cities: UPSERT based on (city_name, country)
-- Weather: INSERT with conflict handling on (city_id, timestamp)
```

**Usage**:
```bash
python scripts/load.py
```

---

### 4. Orchestration (`scripts/pipeline.py`)

**Purpose**: Coordinate complete ETL workflow

**Features**:
- Sequential execution
- Error propagation
- Comprehensive logging
- Execution summary
- Exit code handling

**Usage**:
```bash
python scripts/pipeline.py
```

**Example Output**:
```
================================================================================
🚀 WEATHER DATA PIPELINE STARTED
================================================================================
📡 PHASE 1: EXTRACT
   ✅ Extract complete: 5 records

🔄 PHASE 2: TRANSFORM
   ✅ Transform complete

🗄️  PHASE 3: LOAD
   ✅ Load complete: 5 records loaded

📊 PIPELINE EXECUTION SUMMARY
   Status: ✅ SUCCESS
   Duration: 45.2 seconds
   Records: 5 extracted, 5 loaded
```

---

## 📊 Dashboard

### Interactive Dashboard (`dashboard/app.py`)

**Features**:
- 📈 Real-time temperature trends
- 🌍 Multi-city comparisons
- 💨 Wind speed and humidity metrics
- ☁️ Weather condition distribution
- 🔄 Auto-refresh every 5 minutes
- 📅 Customizable date ranges

**Launch**:
```bash
python dashboard/app.py
```

**Access**: `http://localhost:8050`

### Dashboard Components

1. **Current Conditions Cards**
   - Latest temperature
   - Feels-like temperature
   - Humidity percentage
   - Wind speed

2. **Temperature Trends Chart**
   - Line graph over time
   - Multiple cities overlay
   - Interactive zoom/pan

3. **City Comparison Bar Chart**
   - Average temperatures
   - Side-by-side comparison

4. **Humidity vs Temperature Scatter**
   - Correlation analysis
   - Bubble size = wind speed

5. **Weather Distribution Pie Chart**
   - Percentage breakdown
   - Clear, Cloudy, Rainy, etc.

6. **Detailed Data Table**
   - Last 20 readings
   - All metrics visible

### Static Dashboard (`dashboard/simple_dashboard.py`)

Generates a static HTML report for sharing:

```bash
python dashboard/simple_dashboard.py
```

Output: `dashboard/weather_report.html`

---

## ⏰ Scheduling

### Option 1: Python Scheduler (Cross-Platform)

**Run continuously**:
```bash
python scripts/scheduler.py --time 09:00
```

**Run in background**:
```bash
nohup python scripts/scheduler.py --time 09:00 > scheduler.log 2>&1 &
```

**Arguments**:
- `--time HH:MM`: Daily execution time (24-hour format)
- `--run-now`: Execute immediately on startup

**Example schedules**:
```bash
# Daily at 9:00 AM
python scripts/scheduler.py --time 09:00

# Daily at 2:30 PM with immediate run
python scripts/scheduler.py --time 14:30 --run-now
```

---

### Option 2: Linux Cron (Production)

**Automated setup**:
```bash
chmod +x setup_cron.sh
./setup_cron.sh
```

**Manual setup**:
```bash
crontab -e
```

Add one of these lines:

```bash
# Daily at 9:00 AM
0 9 * * * cd /path/to/weather-data-pipeline && python scripts/pipeline.py >> data/logs/cron.log 2>&1

# Every 6 hours
0 */6 * * * cd /path/to/weather-data-pipeline && python scripts/pipeline.py >> data/logs/cron.log 2>&1

# Every day at midnight
0 0 * * * cd /path/to/weather-data-pipeline && python scripts/pipeline.py >> data/logs/cron.log 2>&1
```

**Cron time format**:
```
┌───────────── minute (0 - 59)
│ ┌───────────── hour (0 - 23)
│ │ ┌───────────── day of month (1 - 31)
│ │ │ ┌───────────── month (1 - 12)
│ │ │ │ ┌───────────── day of week (0 - 6) (Sunday to Saturday)
│ │ │ │ │
* * * * *
```

**Useful cron commands**:
```bash
# List all cron jobs
crontab -l

# Edit cron jobs
crontab -e

# Remove all cron jobs
crontab -r

# View cron logs
grep CRON /var/log/syslog
```

---

## 🔍 Monitoring

### Health Checks

**Run health check**:
```bash
python scripts/health_check.py
```

**Checks performed**:
- ✅ Database connectivity
- ✅ Data freshness (< 25 hours old)
- ✅ Pipeline execution history
- ✅ Data quality metrics
- ✅ City coverage

**Example output**:
```
======================================================================
🏥 PIPELINE HEALTH CHECK
======================================================================
🔍 Checking database connection...
   ✅ Database connection OK

🔍 Checking data freshness...
   Latest data timestamp: 2025-12-11 10:30:00
   Latest extraction: 2025-12-11 10:30:15
   Data age: 2.5 hours
   ✅ Data is fresh (2.5 hours old)

🔍 Checking pipeline execution history...
   📋 Last 5 executions:
      ✅ 2025-12-11 10:30:15 - SUCCESS (5 records)
      ✅ 2025-12-10 09:00:12 - SUCCESS (5 records)
   ✅ Last execution successful

📊 HEALTH CHECK SUMMARY
✅ All checks passed - Pipeline is healthy!
```

---

### Logging

**Log locations**:
```
data/logs/
├── pipeline_20251211_103000.log    # Individual pipeline runs
├── scheduler.log                    # Scheduler activity
└── cron.log                        # Cron execution logs
```

**View logs**:
```bash
# Latest pipeline log
tail -f data/logs/pipeline_*.log | tail -1

# All logs in real-time
tail -f data/logs/*.log

# Search for errors
grep -r "ERROR" data/logs/

# Count successful runs
grep -c "SUCCESS" data/logs/pipeline_*.log
```

---

### Email Notifications

**Configure in `config/.env`**:
```bash
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SENDER_EMAIL=your_email@gmail.com
SENDER_PASSWORD=your_app_password
RECIPIENT_EMAIL=alerts@example.com
```

**For Gmail**:
1. Enable 2-Factor Authentication
2. Generate App Password
3. Use App Password in `.env`

**Integration**:
Add to `pipeline.py`:
```python
from notifications import PipelineNotifier

notifier = PipelineNotifier()
if success:
    notifier.send_success_notification(stats)
else:
    notifier.send_failure_notification(stats, errors)
```

---

## 🐛 Troubleshooting

### Common Issues

#### 1. API Key Invalid
**Error**: `401 Unauthorized`

**Solution**:
```bash
# Wait 10-15 minutes after creating key
# Verify key in .env
grep OPENWEATHER_API_KEY config/.env

# Test manually
curl "http://api.openweathermap.org/data/2.5/weather?q=London&appid=YOUR_KEY"
```

---

#### 2. Database Connection Failed
**Error**: `psycopg2.OperationalError`

**Solution**:
```bash
# Check PostgreSQL is running
sudo systemctl status postgresql

# Test connection
psql -U weather_user -d weather_db -h localhost

# Verify credentials
grep DB_ config/.env

# Check pg_hba.conf authentication
sudo nano /etc/postgresql/*/main/pg_hba.conf
```

---

#### 3. PySpark Java Error
**Error**: `JAVA_HOME is not set`

**Solution**:
```bash
# Install Java
sudo apt install openjdk-11-jdk

# Set JAVA_HOME
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Add to ~/.bashrc for persistence
echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64' >> ~/.bashrc
source ~/.bashrc
```

---

#### 4. Dashboard Not Loading
**Error**: `Module not found` or blank page

**Solution**:
```bash
# Reinstall dashboard dependencies
pip install --upgrade dash plotly pandas

# Check port availability
lsof -i :8050

# Kill existing process
kill -9 $(lsof -t -i:8050)

# Try different port
python dashboard/app.py --port 8051
```

---

#### 5. No Data in Dashboard
**Error**: Empty charts

**Solution**:
```bash
# Verify data in database
psql -U weather_user -d weather_db -c "SELECT COUNT(*) FROM fact_weather;"

# Run pipeline manually
python scripts/pipeline.py

# Check for errors
python scripts/health_check.py
```

---

#### 6. Cron Job Not Running
**Error**: Pipeline not executing automatically

**Solution**:
```bash
# Check cron service
sudo systemctl status cron

# Verify crontab entry
crontab -l | grep pipeline

# Check cron logs
grep CRON /var/log/syslog | tail -20

# Test command manually
cd /path/to/project && python scripts/pipeline.py

# Ensure full paths in crontab
# Use: /usr/bin/python3 /full/path/to/scripts/pipeline.py
```

---

### Debug Mode

Enable verbose logging in any script:

```python
# In scripts/pipeline.py
logging.basicConfig(level=logging.DEBUG)  # Change from INFO to DEBUG
```

Run with Python verbose mode:
```bash
python -v scripts/pipeline.py
```

---

## 🚀 Future Enhancements

### Planned Features

- [ ] **Machine Learning Forecasting**
  - LSTM models for temperature prediction
  - Weather pattern classification
  
- [ ] **Additional Data Sources**
  - Air quality indices
  - UV radiation levels
  - Pollen counts

- [ ] **Advanced Analytics**
  - Historical trend analysis
  - Anomaly detection
  - Comparative city rankings

- [ ] **Enhanced Dashboard**
  - Map visualizations
  - Mobile app version
  - Custom alerts & thresholds

- [ ] **Cloud Deployment**
  - AWS/Azure/GCP integration
  - Containerization with Docker
  - Kubernetes orchestration

- [ ] **Performance Optimization**
  - Data partitioning strategies
  - Query performance tuning
  - Caching layer

- [ ] **Data Quality**
  - Great Expectations integration
  - Automated data profiling
  - Drift detection

### Extending the Project

#### Add New Data Sources
```python
# In scripts/extract.py
def fetch_air_quality(city):
    url = "https://api.airvisual.com/v2/city"
    # Implementation
```

#### Add Machine Learning
```python
# scripts/ml_forecast.py
from sklearn.ensemble import RandomForestRegressor
# Train model on historical data
# Predict next 24-48 hours
```

#### Add More Visualizations
```python
# In dashboard/app.py
def create_heatmap():
    # City temperature heatmap
    # Hourly patterns
```

---

## 🤝 Contributing

Contributions are welcome! Please follow these guidelines:

### How to Contribute

1. **Fork the repository**
2. **Create a feature branch**
   ```bash
   git checkout -b feature/amazing-feature
   ```
3. **Make your changes**
4. **Test thoroughly**
5. **Commit with clear messages**
   ```bash
   git commit -m "Add amazing feature: detailed description"
   ```
6. **Push to your fork**
   ```bash
   git push origin feature/amazing-feature
   ```
7. **Open a Pull Request**

### Code Standards

- Follow PEP 8 style guide
- Add docstrings to functions
- Include unit tests
- Update documentation
- Add logging statements

### Reporting Issues

Use GitHub Issues with:
- Clear title
- Detailed description
- Steps to reproduce
- Expected vs actual behavior
- Environment details (OS, Python version, etc.)

---

## 📄 License

This project is licensed under the MIT License - see below for details:

```
MIT License

Copyright (c) 2025 [Your Name]

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

---

## 📞 Contact & Support

**Project Maintainer**: [Your Name]
- 📧 Email: your.email@example.com
- 💼 LinkedIn: [Your LinkedIn Profile]
- 🐙 GitHub: [@yourusername](https://github.com/yourusername)

**Project Links**:
- 📦 Repository: https://github.com/yourusername/weather-data-pipeline
- 🐛 Issue Tracker: https://github.com/yourusername/weather-data-pipeline/issues
- 📖 Documentation: https://github.com/yourusername/weather-data-pipeline/wiki

---

## 🙏 Acknowledgments

- **OpenWeatherMap** for providing the weather API
- **Apache Spark** community for PySpark
- **Plotly** team for Dash framework
- **PostgreSQL** community for the database
- All contributors and users of this project

---

## 📚 Additional Resources

### Learning Resources
- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [PostgreSQL Tutorial](https://www.postgresql.org/docs/)
- [Plotly Dash Guide](https://dash.plotly.com/)
- [ETL Best Practices](https://www.dataengineering.wiki/)

### Related Projects
- [Airflow Weather Pipeline](https://github.com/airflow-plugins/weather-plugin)
- [Weather Data Warehouse](https://github.com/weather-warehouse)
- [Real-time Weather Dashboard](https://github.com/weather-dashboard)

---

<div align="center">

**⭐ Star this project if you find it helpful!**

Made with ❤️ by [Your Name]

[Report Bug](https://github.com/yourusername/weather-data-pipeline/issues) · 
[Request Feature](https://github.com/yourusername/weather-data-pipeline/issues) · 
[Documentation](https://github.com/yourusername/weather-data-pipeline/wiki)

</div>