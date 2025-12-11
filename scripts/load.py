"""
Weather Data Load Script
Loads transformed Parquet data into PostgreSQL database
"""

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
import os
import logging
from datetime import datetime
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

load_dotenv('config/.env')

class WeatherDataLoader:
    """
    Loads transformed weather data into PostgreSQL
    Handles cities dimension and weather facts tables
    """
    
    def __init__(self):
        """Initialize database connection and Spark"""
        
        # Database connection parameters
        self.db_config = {
            'host': os.getenv('DB_HOST', 'localhost'),
            'port': os.getenv('DB_PORT', '5432'),
            'database': os.getenv('DB_NAME', 'weather_db'),
            'user': os.getenv('DB_USER', 'weather_user'),
            'password': os.getenv('DB_PASSWORD', 'weather_pass_2024')
        }
        
        self.processed_path = os.getenv('PROCESSED_DATA_PATH', './data/processed')
        
        # Initialize Spark for reading Parquet
        self.spark = SparkSession.builder \
            .appName("WeatherDataLoader") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        
        # Track statistics
        self.stats = {
            'cities_inserted': 0,
            'cities_updated': 0,
            'weather_inserted': 0,
            'weather_skipped': 0
        }
        
        logger.info("✅ Loader initialized")
    
    def get_db_connection(self):
        """Create database connection"""
        try:
            conn = psycopg2.connect(**self.db_config)
            logger.info("✅ Database connected")
            return conn
        except psycopg2.Error as e:
            logger.error(f"❌ Database connection failed: {e}")
            raise
    
    def load_parquet_data(self):
        """Load the most recent Parquet files"""
        try:
            # Find latest files
            cities_files = [f for f in os.listdir(self.processed_path) if f.startswith('cities_')]
            weather_files = [f for f in os.listdir(self.processed_path) if f.startswith('weather_')]
            
            if not cities_files or not weather_files:
                raise FileNotFoundError("No parquet files found!")
            
            cities_file = os.path.join(self.processed_path, sorted(cities_files)[-1])
            weather_file = os.path.join(self.processed_path, sorted(weather_files)[-1])
            
            logger.info(f"📂 Loading cities from: {cities_file}")
            logger.info(f"📂 Loading weather from: {weather_file}")
            
            df_cities = self.spark.read.parquet(cities_file)
            df_weather = self.spark.read.parquet(weather_file)
            
            logger.info(f"✅ Loaded {df_cities.count()} cities, {df_weather.count()} weather records")
            
            return df_cities, df_weather
            
        except Exception as e:
            logger.error(f"❌ Failed to load Parquet files: {e}")
            raise
    
    def upsert_cities(self, df_cities, conn):
        """
        Insert or update cities in dimension table
        
        UPSERT = INSERT + UPDATE
        If city exists -> update it
        If city doesn't exist -> insert it
        """
        logger.info("\n🏙️  Loading cities into database...")
        
        cursor = conn.cursor()
        
        try:
            # Convert Spark DataFrame to list of tuples
            cities_data = df_cities.select(
                'city_name', 'country', 'latitude', 'longitude', 'timezone'
            ).collect()
            
            # Prepare data for insertion
            cities_list = [
                (
                    row.city_name,
                    row.country,
                    float(row.latitude) if row.latitude else None,
                    float(row.longitude) if row.longitude else None,
                    str(row.timezone) if row.timezone else None
                )
                for row in cities_data
            ]
            
            # UPSERT SQL using ON CONFLICT (PostgreSQL 9.5+)
            # This is like: "Try to insert, but if it already exists, update it instead"
            upsert_sql = """
                INSERT INTO dim_cities (city_name, country, latitude, longitude, timezone)
                VALUES %s
                ON CONFLICT (city_name, country) 
                DO UPDATE SET
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    timezone = EXCLUDED.timezone,
                    created_at = CURRENT_TIMESTAMP
                RETURNING city_id, 
                    (xmax = 0) AS inserted  -- True if inserted, False if updated
            """
            
            # Execute batch insert
            results = execute_values(
                cursor, 
                upsert_sql, 
                cities_list,
                template="(%s, %s, %s, %s, %s)",
                fetch=True
            )
            
            # Count inserts vs updates
            for result in results:
                if result[1]:  # inserted = True
                    self.stats['cities_inserted'] += 1
                else:
                    self.stats['cities_updated'] += 1
            
            conn.commit()
            
            logger.info(f"   ✅ Cities inserted: {self.stats['cities_inserted']}")
            logger.info(f"   ✅ Cities updated: {self.stats['cities_updated']}")
            
        except Exception as e:
            conn.rollback()
            logger.error(f"❌ Failed to load cities: {e}")
            raise
        finally:
            cursor.close()
    
    def get_city_id_mapping(self, conn):
        """
        Create a mapping of city_name -> city_id
        We need this to create foreign key relationships
        """
        cursor = conn.cursor()
        
        try:
            cursor.execute("SELECT city_id, city_name FROM dim_cities")
            city_mapping = {row[1]: row[0] for row in cursor.fetchall()}
            
            logger.info(f"   📋 Created mapping for {len(city_mapping)} cities")
            return city_mapping
            
        except Exception as e:
            logger.error(f"❌ Failed to create city mapping: {e}")
            raise
        finally:
            cursor.close()
    
    def insert_weather_facts(self, df_weather, city_mapping, conn):
        """
        Insert weather fact data
        Uses city_id from mapping to maintain referential integrity
        """
        logger.info("\n🌡️  Loading weather facts into database...")
        
        cursor = conn.cursor()
        
        try:
            # Convert DataFrame to list
            weather_data = df_weather.collect()
            
            # Prepare data with city_id lookup
            weather_list = []
            for row in weather_data:
                # Get city_id from mapping
                city_id = city_mapping.get(row.city_name)
                
                if not city_id:
                    logger.warning(f"   ⚠️  Skipping record - city '{row.city_name}' not found")
                    self.stats['weather_skipped'] += 1
                    continue
                
                weather_list.append((
                    city_id,
                    row.timestamp,
                    float(row.temperature) if row.temperature else None,
                    float(row.feels_like) if row.feels_like else None,
                    float(row.temp_min) if row.temp_min else None,
                    float(row.temp_max) if row.temp_max else None,
                    int(row.pressure) if row.pressure else None,
                    int(row.humidity) if row.humidity else None,
                    int(row.visibility) if row.visibility else None,
                    float(row.wind_speed) if row.wind_speed else None,
                    int(row.wind_deg) if row.wind_deg else None,
                    int(row.clouds) if row.clouds else None,
                    row.weather_main,
                    row.weather_description,
                    row.sunrise,
                    row.sunset,
                    row.extracted_at
                ))
            
            if not weather_list:
                logger.warning("   ⚠️  No weather data to insert")
                return
            
            # Insert weather data (ignore duplicates based on unique constraint)
            insert_sql = """
                INSERT INTO fact_weather (
                    city_id, timestamp, temperature, feels_like, 
                    temp_min, temp_max, pressure, humidity, visibility,
                    wind_speed, wind_deg, clouds, weather_main, 
                    weather_description, sunrise, sunset, extracted_at
                )
                VALUES %s
                ON CONFLICT (city_id, timestamp) DO NOTHING
                RETURNING weather_id
            """
            
            results = execute_values(
                cursor,
                insert_sql,
                weather_list,
                template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                fetch=True
            )
            
            self.stats['weather_inserted'] = len(results)
            
            conn.commit()
            
            logger.info(f"   ✅ Weather records inserted: {self.stats['weather_inserted']}")
            logger.info(f"   ⚠️  Weather records skipped (duplicates): {len(weather_list) - self.stats['weather_inserted']}")
            
        except Exception as e:
            conn.rollback()
            logger.error(f"❌ Failed to load weather data: {e}")
            raise
        finally:
            cursor.close()
    
    def log_pipeline_execution(self, conn, status, error_message=None):
        """
        Log pipeline execution to monitoring table
        """
        cursor = conn.cursor()
        
        try:
            log_sql = """
                INSERT INTO pipeline_log (
                    pipeline_name, status, records_extracted, 
                    records_loaded, error_message
                )
                VALUES (%s, %s, %s, %s, %s)
            """
            
            cursor.execute(log_sql, (
                'weather_etl',
                status,
                self.stats['cities_inserted'] + self.stats['cities_updated'],
                self.stats['weather_inserted'],
                error_message
            ))
            
            conn.commit()
            logger.info("   ✅ Pipeline execution logged")
            
        except Exception as e:
            logger.error(f"❌ Failed to log execution: {e}")
        finally:
            cursor.close()
    
    def verify_load(self, conn):
        """Verify data was loaded correctly"""
        logger.info("\n🔍 Verifying loaded data...")
        
        cursor = conn.cursor()
        
        try:
            # Check cities count
            cursor.execute("SELECT COUNT(*) FROM dim_cities")
            cities_count = cursor.fetchone()[0]
            logger.info(f"   📊 Total cities in database: {cities_count}")
            
            # Check weather count
            cursor.execute("SELECT COUNT(*) FROM fact_weather")
            weather_count = cursor.fetchone()[0]
            logger.info(f"   📊 Total weather records in database: {weather_count}")
            
            # Show recent records
            cursor.execute("""
                SELECT c.city_name, w.timestamp, w.temperature, w.weather_main
                FROM fact_weather w
                JOIN dim_cities c ON w.city_id = c.city_id
                ORDER BY w.timestamp DESC
                LIMIT 5
            """)
            
            logger.info("\n   📋 Recent weather records:")
            for row in cursor.fetchall():
                logger.info(f"      {row[0]}: {row[2]}°C, {row[3]} at {row[1]}")
            
        except Exception as e:
            logger.error(f"❌ Verification failed: {e}")
        finally:
            cursor.close()
    
    def run(self):
        """Execute complete load pipeline"""
        
        start_time = datetime.now()
        conn = None
        
        try:
            logger.info("="*70)
            logger.info("🚀 Starting Data Load Pipeline")
            logger.info("="*70)
            
            # 1. Load Parquet data
            df_cities, df_weather = self.load_parquet_data()
            
            # 2. Connect to database
            conn = self.get_db_connection()
            
            # 3. Load cities (dimension table first!)
            self.upsert_cities(df_cities, conn)
            
            # 4. Get city mappings
            city_mapping = self.get_city_id_mapping(conn)
            
            # 5. Load weather facts
            self.insert_weather_facts(df_weather, city_mapping, conn)
            
            # 6. Verify
            self.verify_load(conn)
            
            # 7. Log success
            self.log_pipeline_execution(conn, 'SUCCESS')
            
            duration = (datetime.now() - start_time).seconds
            
            logger.info("\n" + "="*70)
            logger.info("✅ LOAD COMPLETE!")
            logger.info("="*70)
            logger.info(f"⏱️  Duration: {duration} seconds")
            logger.info(f"📊 Statistics:")
            logger.info(f"   Cities inserted: {self.stats['cities_inserted']}")
            logger.info(f"   Cities updated: {self.stats['cities_updated']}")
            logger.info(f"   Weather records inserted: {self.stats['weather_inserted']}")
            
            return True
            
        except Exception as e:
            logger.error(f"\n❌ Load pipeline failed: {e}")
            
            if conn:
                self.log_pipeline_execution(conn, 'FAILED', str(e))
            
            return False
            
        finally:
            if conn:
                conn.close()
                logger.info("🔌 Database connection closed")
            
            self.spark.stop()
            logger.info("🛑 Spark stopped")

def main():
    """Script entry point"""
    try:
        loader = WeatherDataLoader()
        success = loader.run()
        
        if success:
            print("\n" + "="*70)
            print("✅ DATA SUCCESSFULLY LOADED INTO PostgreSQL!")
            print("="*70)
            print("\n🎯 Next Steps:")
            print("   1. Query the data in pgAdmin4")
            print("   2. Create the automated pipeline")
            print("   3. Build the dashboard")
            print("="*70)
        else:
            print("\n❌ Load failed! Check logs above.")
            
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        raise

if __name__ == "__main__":
    main()