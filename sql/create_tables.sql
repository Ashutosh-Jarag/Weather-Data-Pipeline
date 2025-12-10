-- Weather Data Warehouse Schema

-- Dimension Table: Cities
CREATE TABLE IF NOT EXISTS dim_cities (
    city_id SERIAL PRIMARY KEY,
    city_name VARCHAR(100) NOT NULL,
    country VARCHAR(100),
    latitude DECIMAL(10, 7),
    longitude DECIMAL(10, 7),
    timezone VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(city_name, country)
);

-- Fact Table: Weather Data
CREATE TABLE IF NOT EXISTS fact_weather (
    weather_id SERIAL PRIMARY KEY,
    city_id INTEGER REFERENCES dim_cities(city_id),
    timestamp TIMESTAMP NOT NULL,
    temperature DECIMAL(5, 2),  -- Celsius
    feels_like DECIMAL(5, 2),
    temp_min DECIMAL(5, 2),
    temp_max DECIMAL(5, 2),
    pressure INTEGER,  -- hPa
    humidity INTEGER,  -- percentage
    visibility INTEGER,  -- meters
    wind_speed DECIMAL(5, 2),  -- m/s
    wind_deg INTEGER,  -- degrees
    clouds INTEGER,  -- percentage
    weather_main VARCHAR(50),  -- Clear, Clouds, Rain, etc.
    weather_description VARCHAR(255),
    sunrise TIMESTAMP,
    sunset TIMESTAMP,
    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(city_id, timestamp)
);

-- Index for faster queries
CREATE INDEX idx_weather_timestamp ON fact_weather(timestamp);
CREATE INDEX idx_weather_city_timestamp ON fact_weather(city_id, timestamp);

-- Aggregated Daily Stats (for dashboard performance)
CREATE TABLE IF NOT EXISTS agg_daily_weather (
    agg_id SERIAL PRIMARY KEY,
    city_id INTEGER REFERENCES dim_cities(city_id),
    date DATE NOT NULL,
    avg_temperature DECIMAL(5, 2),
    max_temperature DECIMAL(5, 2),
    min_temperature DECIMAL(5, 2),
    avg_humidity INTEGER,
    avg_wind_speed DECIMAL(5, 2),
    most_common_weather VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(city_id, date)
);

-- Pipeline Execution Log Table
CREATE TABLE IF NOT EXISTS pipeline_log (
    log_id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(100),
    execution_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20),  -- SUCCESS, FAILED
    records_extracted INTEGER,
    records_loaded INTEGER,
    error_message TEXT,
    duration_seconds INTEGER
);

-- Comments for documentation
COMMENT ON TABLE dim_cities IS 'Dimension table containing city information';
COMMENT ON TABLE fact_weather IS 'Fact table containing detailed weather measurements';
COMMENT ON TABLE agg_daily_weather IS 'Aggregated daily statistics for faster dashboard queries';
COMMENT ON TABLE pipeline_log IS 'ETL pipeline execution history';