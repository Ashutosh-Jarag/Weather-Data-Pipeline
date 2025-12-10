"""
Weather Data Extraction Script
Fetches current weather data from OpenWeatherMap API
"""

import requests
import json
import os
from datetime import datetime
from dotenv import load_dotenv
import logging

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv('config/.env')

class WeatherExtractor:
    """
    Class to handle weather data extraction from OpenWeatherMap API
    """
    
    def __init__(self):
        self.api_key = os.getenv('OPENWEATHER_API_KEY')
        self.cities = os.getenv('CITIES', 'London').split(',')
        self.base_url = "https://api.openweathermap.org/data/2.5/weather"
        self.raw_data_path = os.getenv('RAW_DATA_PATH', './data/raw')
        
        # Validate API key
        if not self.api_key:
            raise ValueError("API key not found! Check your .env file")
        
        # Create data directory if it doesn't exist
        os.makedirs(self.raw_data_path, exist_ok=True)
        
        logger.info(f"Initialized WeatherExtractor for cities: {self.cities}")
    
    def fetch_weather(self, city):
        """
        Fetch weather data for a specific city
        
        Args:
            city (str): Name of the city
            
        Returns:
            dict: Weather data or None if failed
        """
        try:
            # Build API request parameters
            params = {
                'q': city.strip(),
                'appid': self.api_key,
                'units': 'metric'  # Celsius, metric system
            }
            
            # Make API request
            logger.info(f"Fetching weather data for {city}...")
            response = requests.get(self.base_url, params=params, timeout=10)
            
            # Check if request was successful (status code 200)
            response.raise_for_status()
            
            # Parse JSON response
            data = response.json()
            
            # Add metadata
            data['extracted_at'] = datetime.now().isoformat()
            data['extraction_city'] = city.strip()
            
            logger.info(f"Successfully fetched data for {city}")
            return data
            
        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP Error for {city}: {e}")
            if response.status_code == 401:
                logger.error("Invalid API key! Check your .env file")
            elif response.status_code == 404:
                logger.error(f"City '{city}' not found")
        except requests.exceptions.Timeout:
            logger.error(f"Timeout while fetching data for {city}")
        except requests.exceptions.RequestException as e:
            logger.error(f"Request failed for {city}: {e}")
        except json.JSONDecodeError:
            logger.error(f"Failed to parse JSON response for {city}")
        
        return None
    
    def extract_all_cities(self):
        """
        Extract weather data for all configured cities
        
        Returns:
            list: List of weather data dictionaries
        """
        all_data = []
        
        for city in self.cities:
            weather_data = self.fetch_weather(city)
            if weather_data:
                all_data.append(weather_data)
        
        logger.info(f"Extraction complete. Fetched data for {len(all_data)}/{len(self.cities)} cities")
        return all_data
    
    def save_raw_data(self, data):
        """
        Save raw JSON data to file
        
        Args:
            data (list): List of weather data dictionaries
        """
        if not data:
            logger.warning("No data to save")
            return
        
        # Create filename with timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"weather_raw_{timestamp}.json"
        filepath = os.path.join(self.raw_data_path, filename)
        
        # Save to JSON file
        with open(filepath, 'w') as f:
            json.dump(data, f, indent=2)
        
        logger.info(f"Raw data saved to: {filepath}")
        return filepath
    
    def run(self):
        """
        Main execution method
        """
        logger.info("="*50)
        logger.info("Starting Weather Data Extraction")
        logger.info("="*50)
        
        # Extract data
        weather_data = self.extract_all_cities()
        
        # Save raw data
        if weather_data:
            filepath = self.save_raw_data(weather_data)
            logger.info(f"Extraction successful! Data saved to {filepath}")
            return weather_data
        else:
            logger.error("Extraction failed - no data collected")
            return None


def main():
    """
    Script entry point
    """
    try:
        extractor = WeatherExtractor()
        data = extractor.run()
        
        if data:
            print("\n✅ Extraction Complete!")
            print(f"Fetched weather data for {len(data)} cities")
            print("\nSample data (first city):")
            print(json.dumps(data[0], indent=2)[:500] + "...")
        else:
            print("\n❌ Extraction Failed!")
            
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        raise


if __name__ == "__main__":
    main()