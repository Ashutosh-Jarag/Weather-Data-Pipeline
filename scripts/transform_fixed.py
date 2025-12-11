"""
Fixed Weather Data Transformation Script
Handles the actual OpenWeatherMap API response structure
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, from_unixtime, to_timestamp, current_timestamp, 
    explode, coalesce, element_at, when
)
from pyspark.sql.types import TimestampType
import os
import logging
from datetime import datetime
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

load_dotenv('config/.env')

class WeatherTransformerFixed:
    """
    Fixed transformer that properly handles OpenWeatherMap API structure
    """
    
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("WeatherETL") \
            .config("spark.driver.memory", "2g") \
            .config("spark.sql.shuffle.partitions", "2") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        self.raw_path = os.getenv('RAW_DATA_PATH', './data/raw')
        self.processed_path = os.getenv('PROCESSED_DATA_PATH', './data/processed')
        os.makedirs(self.processed_path, exist_ok=True)
        
        logger.info("✅ Spark initialized")
    
    def load_raw_data(self):
        """Load the most recent raw JSON file"""
        try:
            files = [f for f in os.listdir(self.raw_path) if f.startswith('weather_raw_')]
            if not files:
                raise FileNotFoundError("No raw data files found!")
            
            latest_file = sorted(files)[-1]
            json_file = os.path.join(self.raw_path, latest_file)
            
            logger.info(f"📂 Loading: {json_file}")
            
            # Read JSON and let Spark infer schema
            df_raw = self.spark.read.option("multiLine", "true").json(json_file)
            
            logger.info(f"✅ Loaded {df_raw.count()} records")
            logger.info("\n📋 Schema detected:")
            df_raw.printSchema()
            
            return df_raw
            
        except Exception as e:
            logger.error(f"❌ Load failed: {e}")
            raise
    
    def transform_cities(self, df_raw):
        """Extract unique cities"""
        logger.info("\n🏙️  Transforming cities...")
        
        df_cities = df_raw.select(
            col("name").alias("city_name"),
            col("sys.country").alias("country"),
            col("coord.lat").alias("latitude"),
            col("coord.lon").alias("longitude"),
            col("timezone").alias("timezone")
        ).filter(col("name").isNotNull()).distinct()
        
        df_cities = df_cities.withColumn("created_at", current_timestamp())
        
        logger.info(f"   ✅ Extracted {df_cities.count()} cities")
        df_cities.show(10, truncate=False)
        
        return df_cities
    
    def transform_weather_facts(self, df_raw):
        """Transform weather measurements"""
        logger.info("\n🌡️  Transforming weather data...")
        
        # Get first element of weather array (it's always an array with 1 item)
        df_weather = df_raw.select(
            col("name").alias("city_name"),
            
            # Convert Unix timestamp to proper timestamp
            from_unixtime(col("dt")).cast(TimestampType()).alias("timestamp"),
            
            # Temperature data
            col("main.temp").alias("temperature"),
            col("main.feels_like").alias("feels_like"),
            col("main.temp_min").alias("temp_min"),
            col("main.temp_max").alias("temp_max"),
            
            # Atmospheric data
            col("main.pressure").alias("pressure"),
            col("main.humidity").alias("humidity"),
            col("visibility").alias("visibility"),
            
            # Wind data
            col("wind.speed").alias("wind_speed"),
            col("wind.deg").alias("wind_deg"),
            
            # Cloud coverage
            col("clouds.all").alias("clouds"),
            
            # Weather description - get first element from array
            element_at(col("weather.main"), 1).alias("weather_main"),
            element_at(col("weather.description"), 1).alias("weather_description"),
            
            # Sun times
            from_unixtime(col("sys.sunrise")).cast(TimestampType()).alias("sunrise"),
            from_unixtime(col("sys.sunset")).cast(TimestampType()).alias("sunset"),
            
            # Metadata
            to_timestamp(col("extracted_at")).alias("extracted_at")
        )
        
        # Filter out NULL city names and NULL timestamps
        df_weather = df_weather.filter(
            col("city_name").isNotNull() & col("timestamp").isNotNull()
        )
        
        logger.info(f"   ✅ Transformed {df_weather.count()} weather records")
        
        # Show sample
        logger.info("\n   📊 Sample data:")
        df_weather.select(
            "city_name", "timestamp", "temperature", 
            "humidity", "weather_main", "weather_description"
        ).show(5, truncate=False)
        
        return df_weather
    
    def data_quality_checks(self, df_cities, df_weather):
        """Perform data quality validations"""
        logger.info("\n🔍 Data Quality Checks:")
        
        # Cities checks
        null_cities = df_cities.filter(col("city_name").isNull()).count()
        logger.info(f"   Cities with NULL names: {null_cities}")
        
        # Weather checks
        null_temps = df_weather.filter(col("temperature").isNull()).count()
        null_timestamps = df_weather.filter(col("timestamp").isNull()).count()
        
        logger.info(f"   Weather records with NULL temperature: {null_temps}")
        logger.info(f"   Weather records with NULL timestamp: {null_timestamps}")
        
        # Temperature range check
        temp_stats = df_weather.select("temperature").summary("min", "max")
        logger.info(f"   Temperature range:")
        temp_stats.show()
        
        # City coverage
        cities_with_data = df_weather.select("city_name").distinct().count()
        total_cities = df_cities.count()
        logger.info(f"   Cities with weather data: {cities_with_data}/{total_cities}")
        
        if cities_with_data < total_cities:
            logger.warning(f"   ⚠️  {total_cities - cities_with_data} cities missing weather data!")
    
    def save_data(self, df_cities, df_weather):
        """Save to Parquet files"""
        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            
            cities_path = os.path.join(self.processed_path, f"cities_{timestamp}.parquet")
            weather_path = os.path.join(self.processed_path, f"weather_{timestamp}.parquet")
            
            df_cities.write.mode("overwrite").parquet(cities_path)
            df_weather.write.mode("overwrite").parquet(weather_path)
            
            logger.info(f"\n✅ Cities saved: {cities_path}")
            logger.info(f"✅ Weather saved: {weather_path}")
            
            return cities_path, weather_path
            
        except Exception as e:
            logger.error(f"❌ Save failed: {e}")
            raise
    
    def run(self):
        """Execute full transformation pipeline"""
        try:
            logger.info("="*70)
            logger.info("🚀 Weather Data Transformation Pipeline")
            logger.info("="*70)
            
            # 1. Load
            df_raw = self.load_raw_data()
            
            # 2. Transform
            df_cities = self.transform_cities(df_raw)
            df_weather = self.transform_weather_facts(df_raw)
            
            # 3. Validate
            self.data_quality_checks(df_cities, df_weather)
            
            # 4. Save
            cities_path, weather_path = self.save_data(df_cities, df_weather)
            
            logger.info("\n" + "="*70)
            logger.info("✅ TRANSFORMATION COMPLETE!")
            logger.info("="*70)
            
            return cities_path, weather_path
            
        except Exception as e:
            logger.error(f"❌ Pipeline failed: {e}")
            raise
        finally:
            self.spark.stop()
            logger.info("🛑 Spark stopped")

def main():
    try:
        transformer = WeatherTransformerFixed()
        cities_path, weather_path = transformer.run()
        
        print("\n" + "="*70)
        print("✅ SUCCESS!")
        print("="*70)
        print(f"📁 Cities: {cities_path}")
        print(f"📁 Weather: {weather_path}")
        print("\n🎯 Next Step: Load into PostgreSQL")
        print("="*70)
        
    except Exception as e:
        print(f"\n❌ Failed: {e}")
        raise

if __name__ == "__main__":
    main()