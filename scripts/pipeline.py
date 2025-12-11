"""
Weather Data Pipeline Orchestrator
Coordinates the full ETL pipeline: Extract -> Transform -> Load
"""

import logging
import sys
from datetime import datetime
from pathlib import Path

# Import our ETL modules
from extract import WeatherExtractor
from transform_fixed import WeatherTransformerFixed
from load import WeatherDataLoader

# Setup logging
log_dir = Path('./data/logs')
log_dir.mkdir(parents=True, exist_ok=True)

log_file = log_dir / f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)


class WeatherPipeline:
    """
    Complete ETL Pipeline Orchestrator
    Manages the entire data pipeline workflow
    """
    
    def __init__(self):
        self.start_time = datetime.now()
        self.stats = {
            'extract_success': False,
            'transform_success': False,
            'load_success': False,
            'records_extracted': 0,
            'records_transformed': 0,
            'records_loaded': 0,
            'errors': []
        }
        
        logger.info("="*80)
        logger.info("🚀 WEATHER DATA PIPELINE STARTED")
        logger.info("="*80)
        logger.info(f"⏰ Start Time: {self.start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info(f"📝 Log File: {log_file}")
    
    def run_extract(self):
        """
        Phase 1: Extract data from API
        """
        logger.info("\n" + "="*80)
        logger.info("📡 PHASE 1: EXTRACT")
        logger.info("="*80)
        
        try:
            extractor = WeatherExtractor()
            weather_data = extractor.run()
            
            if weather_data and len(weather_data) > 0:
                self.stats['extract_success'] = True
                self.stats['records_extracted'] = len(weather_data)
                logger.info(f"✅ Extract phase complete: {len(weather_data)} records")
                return True
            else:
                logger.error("❌ Extract phase failed: No data returned")
                self.stats['errors'].append("Extract: No data returned from API")
                return False
                
        except Exception as e:
            logger.error(f"❌ Extract phase failed: {e}")
            self.stats['errors'].append(f"Extract: {str(e)}")
            return False
    
    def run_transform(self):
        """
        Phase 2: Transform data with PySpark
        """
        logger.info("\n" + "="*80)
        logger.info("🔄 PHASE 2: TRANSFORM")
        logger.info("="*80)
        
        try:
            transformer = WeatherTransformerFixed()
            cities_path, weather_path = transformer.run()
            
            if cities_path and weather_path:
                self.stats['transform_success'] = True
                logger.info(f"✅ Transform phase complete")
                logger.info(f"   📁 Cities: {cities_path}")
                logger.info(f"   📁 Weather: {weather_path}")
                return True
            else:
                logger.error("❌ Transform phase failed: No output files")
                self.stats['errors'].append("Transform: No output files generated")
                return False
                
        except Exception as e:
            logger.error(f"❌ Transform phase failed: {e}")
            self.stats['errors'].append(f"Transform: {str(e)}")
            return False
    
    def run_load(self):
        """
        Phase 3: Load data into PostgreSQL
        """
        logger.info("\n" + "="*80)
        logger.info("🗄️  PHASE 3: LOAD")
        logger.info("="*80)
        
        try:
            loader = WeatherDataLoader()
            success = loader.run()
            
            if success:
                self.stats['load_success'] = True
                self.stats['records_loaded'] = loader.stats['weather_inserted']
                logger.info(f"✅ Load phase complete: {self.stats['records_loaded']} records loaded")
                return True
            else:
                logger.error("❌ Load phase failed")
                self.stats['errors'].append("Load: Database insertion failed")
                return False
                
        except Exception as e:
            logger.error(f"❌ Load phase failed: {e}")
            self.stats['errors'].append(f"Load: {str(e)}")
            return False
    
    def generate_summary(self):
        """
        Generate pipeline execution summary
        """
        end_time = datetime.now()
        duration = (end_time - self.start_time).total_seconds()
        
        logger.info("\n" + "="*80)
        logger.info("📊 PIPELINE EXECUTION SUMMARY")
        logger.info("="*80)
        
        # Overall status
        if all([self.stats['extract_success'], 
                self.stats['transform_success'], 
                self.stats['load_success']]):
            status = "✅ SUCCESS"
            logger.info(f"Status: {status}")
        else:
            status = "❌ FAILED"
            logger.info(f"Status: {status}")
        
        # Timing
        logger.info(f"\n⏱️  Timing:")
        logger.info(f"   Start:    {self.start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info(f"   End:      {end_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info(f"   Duration: {duration:.2f} seconds ({duration/60:.2f} minutes)")
        
        # Phase Results
        logger.info(f"\n📋 Phase Results:")
        logger.info(f"   Extract:   {'✅ Success' if self.stats['extract_success'] else '❌ Failed'}")
        logger.info(f"   Transform: {'✅ Success' if self.stats['transform_success'] else '❌ Failed'}")
        logger.info(f"   Load:      {'✅ Success' if self.stats['load_success'] else '❌ Failed'}")
        
        # Record Counts
        logger.info(f"\n📊 Records Processed:")
        logger.info(f"   Extracted:   {self.stats['records_extracted']}")
        logger.info(f"   Transformed: {self.stats['records_transformed']}")
        logger.info(f"   Loaded:      {self.stats['records_loaded']}")
        
        # Errors
        if self.stats['errors']:
            logger.info(f"\n⚠️  Errors Encountered:")
            for i, error in enumerate(self.stats['errors'], 1):
                logger.info(f"   {i}. {error}")
        
        logger.info("\n" + "="*80)
        logger.info(f"📝 Full logs available at: {log_file}")
        logger.info("="*80)
        
        return status == "✅ SUCCESS"
    
    def run(self):
        """
        Execute complete ETL pipeline
        """
        try:
            # Phase 1: Extract
            if not self.run_extract():
                logger.error("⛔ Pipeline stopped: Extract phase failed")
                self.generate_summary()
                return False
            
            # Phase 2: Transform
            if not self.run_transform():
                logger.error("⛔ Pipeline stopped: Transform phase failed")
                self.generate_summary()
                return False
            
            # Phase 3: Load
            if not self.run_load():
                logger.error("⛔ Pipeline stopped: Load phase failed")
                self.generate_summary()
                return False
            
            # Success!
            success = self.generate_summary()
            return success
            
        except KeyboardInterrupt:
            logger.warning("\n⚠️  Pipeline interrupted by user")
            self.stats['errors'].append("User interrupted execution")
            self.generate_summary()
            return False
            
        except Exception as e:
            logger.error(f"\n❌ Unexpected pipeline error: {e}")
            self.stats['errors'].append(f"Unexpected: {str(e)}")
            self.generate_summary()
            return False


def main():
    """
    Pipeline entry point
    """
    pipeline = WeatherPipeline()
    success = pipeline.run()
    
    # Exit with appropriate code (0 = success, 1 = failure)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()