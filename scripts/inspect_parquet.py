"""
Parquet Inspector Script
Reads and displays transformed Parquet data
"""

from pyspark.sql import SparkSession
import os

def inspect_parquet():
    """Inspect the most recent Parquet files"""
    
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("ParquetInspector") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    processed_path = './data/processed'
    
    # Find latest files
    cities_files = [f for f in os.listdir(processed_path) if f.startswith('cities_')]
    weather_files = [f for f in os.listdir(processed_path) if f.startswith('weather_')]
    
    if not cities_files or not weather_files:
        print("❌ No parquet files found. Run transform.py first!")
        return
    
    # Get latest files
    latest_cities = os.path.join(processed_path, sorted(cities_files)[-1])
    latest_weather = os.path.join(processed_path, sorted(weather_files)[-1])
    
    print("="*70)
    print("📊 CITIES DATA")
    print("="*70)
    df_cities = spark.read.parquet(latest_cities)
    print(f"Total cities: {df_cities.count()}")
    df_cities.show(10, truncate=False)
    
    print("\n" + "="*70)
    print("🌡️  WEATHER DATA")
    print("="*70)
    df_weather = spark.read.parquet(latest_weather)
    print(f"Total weather records: {df_weather.count()}")
    df_weather.show(10, truncate=False)
    
    print("\n" + "="*70)
    print("📈 STATISTICS")
    print("="*70)
    df_weather.describe(['temperature', 'humidity', 'wind_speed']).show()
    
    print("\n" + "="*70)
    print("🌍 TEMPERATURE BY CITY")
    print("="*70)
    df_weather.groupBy("city_name") \
        .agg({"temperature": "avg", "humidity": "avg"}) \
        .orderBy("avg(temperature)", ascending=False) \
        .show()
    
    spark.stop()

if __name__ == "__main__":
    inspect_parquet()