"""
Weather Data Transformation Script
Transforms raw JSON data using PySpark into structured format
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, from_unixtime, to_timestamp, 
    current_timestamp, explode, concat_ws
)
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, IntegerType, LongType, ArrayType
)
import os
import logging
from datetime import datetime
from dotenv import load_dotenv

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv('config/.env')

class WeatherTransformer:
    """
    PySpark-based weather data transformer
    Cleans and structures raw JSON data for database loading
    """
    
    def __init__(self):
        """Initialize Spark session and paths"""
        
        # Create Spark session
        # This is like starting your Spark "kitchen"
        self.spark = SparkSession.builder \
            .appName("WeatherDataTransformation") \
            .config("spark.driver.memory", "2g") \
            .config("spark.sql.shuffle.partitions", "2") \
            .getOrCreate()
        
        # Set log level to reduce noise
        self.spark.sparkContext.setLogLevel("WARN")
        
        # Paths
        self.raw_path = os.getenv('RAW_DATA_PATH', './data/raw')
        self.processed_path = os.getenv('PROCESSED_DATA_PATH', './data/processed')
        
        # Create processed directory
        os.makedirs(self.processed_path, exist_ok=True)
        
        logger.info("✅ Spark session initialized")
        logger.info(f"   Spark version: {self.spark.version}")
    
    def define_schema(self):
        """
        Define expected JSON schema for better performance
        This tells Spark exactly what structure to expect
        """
        
        # Weather array item schema
        weather_schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("main", StringType(), True),
            StructField("description", StringType(), True),
            StructField("icon", StringType(), True)
        ])
        
        # Main weather metrics schema
        main_schema = StructType([
            StructField("temp", DoubleType(), True),
            StructField("feels_like", DoubleType(), True),
            StructField("temp_min", DoubleType(), True),
            StructField("temp_max", DoubleType(), True),
            StructField("pressure", IntegerType(), True),
            StructField("humidity", IntegerType(), True),
            StructField("sea_level", IntegerType(), True),
            StructField("grnd_level", IntegerType(), True)
        ])
        
        # Wind schema
        wind_schema = StructType([
            StructField("speed", DoubleType(), True),
            StructField("deg", IntegerType(), True),
            StructField("gust", DoubleType(), True)
        ])
        
        # Clouds schema
        clouds_schema = StructType([
            StructField("all", IntegerType(), True)
        ])
        
        # Sys schema (country, sunrise, sunset)
        sys_schema = StructType([
            StructField("type", IntegerType(), True),
            StructField("id", IntegerType(), True),
            StructField("country", StringType(), True),
            StructField("sunrise", LongType(), True),
            StructField("sunset", LongType(), True)
        ])
        
        # Coordinates schema
        coord_schema = StructType([
            StructField("lon", DoubleType(), True),
            StructField("lat", DoubleType(), True)
        ])
        
        # Complete schema
        schema = StructType([
            StructField("coord", coord_schema, True),
            StructField("weather", ArrayType(weather_schema), True),
            StructField("base", StringType(), True),
            StructField("main", main_schema, True),
            StructField("visibility", IntegerType(), True),
            StructField("wind", wind_schema, True),
            StructField("clouds", clouds_schema, True),
            StructField("dt", LongType(), True),
            StructField("sys", sys_schema, True),
            StructField("timezone", IntegerType(), True),
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("cod", IntegerType(), True),
            StructField("extracted_at", StringType(), True),
            StructField("extraction_city", StringType(), True)
        ])
        
        return schema
    
    def load_raw_data(self, filepath=None):
        """
        Load raw JSON data into Spark DataFrame
        
        Args:
            filepath: Specific file to load, or None for latest
        """
        try:
            if filepath:
                # Load specific file
                json_file = filepath
            else:
                # Find most recent file
                files = [f for f in os.listdir(self.raw_path) if f.startswith('weather_raw_')]
                if not files:
                    raise FileNotFoundError("No raw data files found!")
                
                latest_file = sorted(files)[-1]
                json_file = os.path.join(self.raw_path, latest_file)
            
            logger.info(f"📂 Loading data from: {json_file}")
            
            # Read JSON with schema
            schema = self.define_schema()
            df_raw = self.spark.read.schema(schema).json(json_file)
            
            count = df_raw.count()
            logger.info(f"✅ Loaded {count} records")
            
            return df_raw
            
        except Exception as e:
            logger.error(f"❌ Failed to load raw data: {e}")
            raise
    
    def transform_cities(self, df_raw):
        """
        Transform city dimension data
        Extracts unique city information
        """
        logger.info("🏙️  Transforming city dimension...")
        
        # Select and flatten city data
        df_cities = df_raw.select(
            col("name").alias("city_name"),
            col("sys.country").alias("country"),
            col("coord.lat").alias("latitude"),
            col("coord.lon").alias("longitude"),
            col("timezone").alias("timezone")
        ).distinct()
        
        # Add metadata
        df_cities = df_cities.withColumn(
            "created_at", 
            current_timestamp()
        )
        
        logger.info(f"   ✅ {df_cities.count()} unique cities")
        
        return df_cities
    
    def transform_weather_facts(self, df_raw):
        """
        Transform weather fact data
        Flattens nested JSON and converts timestamps
        """
        logger.info("🌡️  Transforming weather facts...")
        
        # Explode weather array (it's an array with usually 1 item)
        # This "unnests" the array into separate rows
        df_exploded = df_raw.withColumn("weather_item", explode(col("weather")))
        
        # Select and flatten all fields
        df_weather = df_exploded.select(
            # City identifier (we'll join with city_id later)
            col("name").alias("city_name"),
            
            # Timestamp - convert Unix timestamp to readable format
            from_unixtime(col("dt")).cast("timestamp").alias("timestamp"),
            
            # Temperature metrics
            col("main.temp").alias("temperature"),
            col("main.feels_like").alias("feels_like"),
            col("main.temp_min").alias("temp_min"),
            col("main.temp_max").alias("temp_max"),
            
            # Atmospheric conditions
            col("main.pressure").alias("pressure"),
            col("main.humidity").alias("humidity"),
            col("visibility").alias("visibility"),
            
            # Wind
            col("wind.speed").alias("wind_speed"),
            col("wind.deg").alias("wind_deg"),
            
            # Clouds
            col("clouds.all").alias("clouds"),
            
            # Weather description
            col("weather_item.main").alias("weather_main"),
            col("weather_item.description").alias("weather_description"),
            
            # Sun times
            from_unixtime(col("sys.sunrise")).cast("timestamp").alias("sunrise"),
            from_unixtime(col("sys.sunset")).cast("timestamp").alias("sunset"),
            
            # Metadata
            to_timestamp(col("extracted_at")).alias("extracted_at")
        )
        
        logger.info(f"   ✅ {df_weather.count()} weather records")
        
        return df_weather
    
    def show_sample_data(self, df, name, n=5):
        """Display sample data for verification"""
        logger.info(f"\n{'='*60}")
        logger.info(f"📊 Sample {name} Data (showing {n} rows)")
        logger.info(f"{'='*60}")
        df.show(n, truncate=False)
        logger.info(f"Schema:")
        df.printSchema()
    
    def save_transformed_data(self, df_cities, df_weather):
        """
        Save transformed data to Parquet format
        Parquet = columnar storage format (very efficient for analytics)
        """
        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            
            # Save cities
            cities_path = os.path.join(self.processed_path, f"cities_{timestamp}.parquet")
            df_cities.write.mode("overwrite").parquet(cities_path)
            logger.info(f"✅ Cities saved to: {cities_path}")
            
            # Save weather facts
            weather_path = os.path.join(self.processed_path, f"weather_{timestamp}.parquet")
            df_weather.write.mode("overwrite").parquet(weather_path)
            logger.info(f"✅ Weather saved to: {weather_path}")
            
            return cities_path, weather_path
            
        except Exception as e:
            logger.error(f"❌ Failed to save data: {e}")
            raise
    
    def run(self, show_samples=True):
        """
        Main transformation pipeline
        """
        try:
            logger.info("="*60)
            logger.info("🚀 Starting Weather Data Transformation")
            logger.info("="*60)
            
            # Step 1: Load raw data
            df_raw = self.load_raw_data()
            
            # Step 2: Transform cities
            df_cities = self.transform_cities(df_raw)
            
            # Step 3: Transform weather facts
            df_weather = self.transform_weather_facts(df_raw)
            
            # Step 4: Show samples
            if show_samples:
                self.show_sample_data(df_cities, "Cities", 5)
                self.show_sample_data(df_weather, "Weather", 5)
            
            # Step 5: Data quality checks
            logger.info("\n🔍 Data Quality Checks:")
            logger.info(f"   Cities with NULL names: {df_cities.filter(col('city_name').isNull()).count()}")
            logger.info(f"   Weather records with NULL temp: {df_weather.filter(col('temperature').isNull()).count()}")
            
            # Step 6: Save transformed data
            cities_path, weather_path = self.save_transformed_data(df_cities, df_weather)
            
            logger.info("\n" + "="*60)
            logger.info("✅ Transformation Complete!")
            logger.info("="*60)
            
            return cities_path, weather_path
            
        except Exception as e:
            logger.error(f"❌ Transformation failed: {e}")
            raise
        finally:
            # Always stop Spark session
            self.spark.stop()
            logger.info("🛑 Spark session stopped")

def main():
    """Script entry point"""
    try:
        transformer = WeatherTransformer()
        cities_path, weather_path = transformer.run(show_samples=True)
        
        print("\n" + "="*60)
        print("✅ TRANSFORMATION SUCCESSFUL!")
        print("="*60)
        print(f"📁 Cities data: {cities_path}")
        print(f"📁 Weather data: {weather_path}")
        print("\nNext step: Load data into PostgreSQL")
        
    except Exception as e:
        print(f"\n❌ Transformation failed: {e}")
        raise

if __name__ == "__main__":
    main()