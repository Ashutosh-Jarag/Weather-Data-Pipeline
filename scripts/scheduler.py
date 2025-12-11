"""
Weather Pipeline Scheduler
Schedules the ETL pipeline to run at specified times
"""

import schedule
import time
import logging
from datetime import datetime
import subprocess
import sys
from pathlib import Path

# Setup logging
log_dir = Path('./data/logs')
log_dir.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_dir / 'scheduler.log'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)


class PipelineScheduler:
    """
    Manages scheduled execution of the weather pipeline
    """
    
    def __init__(self):
        self.pipeline_script = Path(__file__).parent / 'pipeline.py'
        self.execution_count = 0
        
        logger.info("="*70)
        logger.info("🕐 PIPELINE SCHEDULER INITIALIZED")
        logger.info("="*70)
        logger.info(f"📝 Pipeline script: {self.pipeline_script}")
        logger.info(f"⏰ Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    def run_pipeline(self):
        """
        Execute the pipeline script
        """
        self.execution_count += 1
        
        logger.info("\n" + "="*70)
        logger.info(f"🚀 SCHEDULED EXECUTION #{self.execution_count}")
        logger.info("="*70)
        logger.info(f"⏰ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        
        try:
            # Run pipeline as subprocess
            result = subprocess.run(
                [sys.executable, str(self.pipeline_script)],
                capture_output=True,
                text=True,
                timeout=600  # 10 minute timeout
            )
            
            if result.returncode == 0:
                logger.info("✅ Pipeline execution successful")
            else:
                logger.error(f"❌ Pipeline execution failed (exit code: {result.returncode})")
                logger.error(f"Error output: {result.stderr}")
            
            # Log output
            if result.stdout:
                logger.debug(f"Pipeline output:\n{result.stdout}")
                
        except subprocess.TimeoutExpired:
            logger.error("❌ Pipeline execution timed out (>10 minutes)")
        except Exception as e:
            logger.error(f"❌ Failed to run pipeline: {e}")
        
        logger.info(f"✅ Scheduled execution #{self.execution_count} complete")
        logger.info(f"⏰ Next run scheduled for: {schedule.next_run()}")
    
    def start(self, schedule_time="09:00"):
        """
        Start the scheduler
        
        Args:
            schedule_time: Time to run daily (24-hour format, e.g., "09:00")
        """
        logger.info(f"\n📅 Scheduling pipeline to run daily at {schedule_time}")
        
        # Schedule daily execution
        schedule.every().day.at(schedule_time).do(self.run_pipeline)
        
        # Optional: Run immediately on start (comment out if not needed)
        # logger.info("🔄 Running pipeline immediately on startup...")
        # self.run_pipeline()
        
        logger.info(f"\n✅ Scheduler active!")
        logger.info(f"⏰ Next scheduled run: {schedule.next_run()}")
        logger.info("\n💡 Press Ctrl+C to stop the scheduler\n")
        
        # Keep running
        try:
            while True:
                schedule.run_pending()
                time.sleep(60)  # Check every minute
                
        except KeyboardInterrupt:
            logger.info("\n⚠️  Scheduler stopped by user")
            logger.info(f"📊 Total executions: {self.execution_count}")
            logger.info("👋 Goodbye!")


def main():
    """
    Scheduler entry point
    """
    import argparse
    
    parser = argparse.ArgumentParser(description='Weather Pipeline Scheduler')
    parser.add_argument(
        '--time',
        type=str,
        default='09:00',
        help='Daily execution time in HH:MM format (24-hour, default: 09:00)'
    )
    parser.add_argument(
        '--run-now',
        action='store_true',
        help='Run pipeline immediately on startup'
    )
    
    args = parser.parse_args()
    
    scheduler = PipelineScheduler()
    
    if args.run_now:
        logger.info("🔄 Running pipeline immediately...")
        scheduler.run_pipeline()
    
    scheduler.start(schedule_time=args.time)


if __name__ == "__main__":
    main()