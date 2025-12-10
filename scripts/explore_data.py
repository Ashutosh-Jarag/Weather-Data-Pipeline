"""
Data Explorer Script
Helps understand the structure of extracted weather data
"""

import json
import os
from datetime import datetime

def explore_latest_data():
    """
    Load and explore the most recent extracted data
    """
    raw_path = './data/raw'
    
    # Find most recent file
    files = [f for f in os.listdir(raw_path) if f.startswith('weather_raw_')]
    if not files:
        print("❌ No data files found. Run extract.py first!")
        return
    
    latest_file = sorted(files)[-1]
    filepath = os.path.join(raw_path, latest_file)
    
    print(f"📂 Reading: {latest_file}\n")
    
    # Load JSON data
    with open(filepath, 'r') as f:
        data = json.load(f)
    
    print(f"✅ Loaded data for {len(data)} cities\n")
    print("="*60)
    
    # Analyze first city in detail
    if data:
        city_data = data[0]
        print(f"🏙️  CITY: {city_data.get('name')}, {city_data.get('sys', {}).get('country')}")
        print("="*60)
        
        # Coordinates
        print("\n📍 LOCATION:")
        coord = city_data.get('coord', {})
        print(f"   Latitude:  {coord.get('lat')}")
        print(f"   Longitude: {coord.get('lon')}")
        
        # Main weather metrics
        print("\n🌡️  TEMPERATURE:")
        main = city_data.get('main', {})
        print(f"   Current:    {main.get('temp')}°C")
        print(f"   Feels like: {main.get('feels_like')}°C")
        print(f"   Min:        {main.get('temp_min')}°C")
        print(f"   Max:        {main.get('temp_max')}°C")
        
        print("\n💧 ATMOSPHERIC:")
        print(f"   Humidity: {main.get('humidity')}%")
        print(f"   Pressure: {main.get('pressure')} hPa")
        
        # Weather condition
        print("\n☁️  CONDITION:")
        weather = city_data.get('weather', [{}])[0]
        print(f"   Main:        {weather.get('main')}")
        print(f"   Description: {weather.get('description')}")
        
        # Wind
        print("\n💨 WIND:")
        wind = city_data.get('wind', {})
        print(f"   Speed:     {wind.get('speed')} m/s")
        print(f"   Direction: {wind.get('deg')}°")
        
        # Clouds and visibility
        print("\n🌫️  VISIBILITY:")
        print(f"   Clouds:     {city_data.get('clouds', {}).get('all')}%")
        print(f"   Visibility: {city_data.get('visibility')} meters")
        
        # Sun times
        print("\n🌅 SUN:")
        sys = city_data.get('sys', {})
        sunrise = datetime.fromtimestamp(sys.get('sunrise', 0))
        sunset = datetime.fromtimestamp(sys.get('sunset', 0))
        print(f"   Sunrise: {sunrise.strftime('%H:%M:%S')}")
        print(f"   Sunset:  {sunset.strftime('%H:%M:%S')}")
        
        # Timestamp
        print("\n⏰ TIMING:")
        dt = datetime.fromtimestamp(city_data.get('dt', 0))
        print(f"   Data timestamp: {dt.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"   Extracted at:   {city_data.get('extracted_at')}")
        
        print("\n" + "="*60)
        print("\n🗂️  FULL JSON STRUCTURE:")
        print("="*60)
        print(json.dumps(city_data, indent=2))
        
    # Summary for all cities
    print("\n" + "="*60)
    print("📊 SUMMARY - ALL CITIES")
    print("="*60)
    
    for city_data in data:
        name = city_data.get('name')
        temp = city_data.get('main', {}).get('temp')
        weather_desc = city_data.get('weather', [{}])[0].get('description')
        print(f"   {name:15} {temp:5.1f}°C - {weather_desc}")

if __name__ == "__main__":
    explore_latest_data()