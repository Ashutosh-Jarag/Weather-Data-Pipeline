"""
Pipeline Health Check Script
Monitors pipeline execution and data freshness
"""

import psycopg2
import os
from datetime import datetime, timedelta
from dotenv import load_dotenv
import sys

load_dotenv('config/.env')


class PipelineHealthCheck:
    """Check pipeline health and data freshness"""
    
    def __init__(self):
        self.db_config = {
            'host': os.getenv('DB_HOST'),
            'port': os.getenv('DB_PORT'),
            'database': os.getenv('DB_NAME'),
            'user': os.getenv('DB_USER'),
            'password': os.getenv('DB_PASSWORD')
        }
        self.issues = []
    
    def check_database_connection(self):
        """Test database connectivity"""
        print("🔍 Checking database connection...")
        try:
            conn = psycopg2.connect(**self.db_config)
            conn.close()
            print("   ✅ Database connection OK")
            return True
        except Exception as e:
            print(f"   ❌ Database connection failed: {e}")
            self.issues.append(f"Database connection: {e}")
            return False
    
    def check_data_freshness(self):
        """Check if data is recent (within last 25 hours)"""
        print("\n🔍 Checking data freshness...")
        try:
            conn = psycopg2.connect(**self.db_config)
            cursor = conn.cursor()
            
            # Check most recent weather data
            cursor.execute("""
                SELECT MAX(timestamp) as latest_data,
                       MAX(extracted_at) as latest_extraction
                FROM fact_weather
            """)
            
            result = cursor.fetchone()
            latest_data = result[0]
            latest_extraction = result[1]
            
            if not latest_data:
                print("   ⚠️  No weather data found in database")
                self.issues.append("No weather data in database")
                return False
            
            # Check if data is fresh (within last 25 hours)
            time_diff = datetime.now() - latest_extraction.replace(tzinfo=None)
            hours_old = time_diff.total_seconds() / 3600
            
            print(f"   Latest data timestamp: {latest_data}")
            print(f"   Latest extraction: {latest_extraction}")
            print(f"   Data age: {hours_old:.1f} hours")
            
            if hours_old > 25:
                print(f"   ⚠️  Data is stale (>{hours_old:.1f} hours old)")
                self.issues.append(f"Data is {hours_old:.1f} hours old")
                return False
            else:
                print(f"   ✅ Data is fresh ({hours_old:.1f} hours old)")
                return True
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"   ❌ Failed to check data freshness: {e}")
            self.issues.append(f"Data freshness check: {e}")
            return False
    
    def check_pipeline_logs(self):
        """Check recent pipeline execution logs"""
        print("\n🔍 Checking pipeline execution history...")
        try:
            conn = psycopg2.connect(**self.db_config)
            cursor = conn.cursor()
            
            # Get last 5 executions
            cursor.execute("""
                SELECT execution_time, status, records_loaded, error_message
                FROM pipeline_log
                ORDER BY execution_time DESC
                LIMIT 5
            """)
            
            logs = cursor.fetchall()
            
            if not logs:
                print("   ⚠️  No pipeline logs found")
                return True
            
            print(f"   📋 Last {len(logs)} executions:")
            for log in logs:
                status_icon = "✅" if log[1] == "SUCCESS" else "❌"
                print(f"      {status_icon} {log[0]} - {log[1]} ({log[2]} records)")
                if log[3]:
                    print(f"         Error: {log[3]}")
            
            # Check if last execution was successful
            if logs[0][1] != "SUCCESS":
                print(f"   ⚠️  Last pipeline execution failed")
                self.issues.append(f"Last execution failed: {logs[0][3]}")
                return False
            else:
                print("   ✅ Last execution successful")
                return True
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"   ❌ Failed to check logs: {e}")
            return True  # Don't fail health check if logs unavailable
    
    def check_data_quality(self):
        """Check for data quality issues"""
        print("\n🔍 Checking data quality...")
        try:
            conn = psycopg2.connect(**self.db_config)
            cursor = conn.cursor()
            
            # Check for NULL temperatures
            cursor.execute("""
                SELECT COUNT(*) FROM fact_weather WHERE temperature IS NULL
            """)
            null_temps = cursor.fetchone()[0]
            
            if null_temps > 0:
                print(f"   ⚠️  {null_temps} records with NULL temperature")
                self.issues.append(f"{null_temps} NULL temperatures")
            else:
                print("   ✅ No NULL temperatures")
            
            # Check city coverage
            cursor.execute("""
                SELECT COUNT(DISTINCT c.city_id) as cities_with_data,
                       (SELECT COUNT(*) FROM dim_cities) as total_cities
                FROM dim_cities c
                LEFT JOIN fact_weather w ON c.city_id = w.city_id
                WHERE w.city_id IS NOT NULL
            """)
            
            coverage = cursor.fetchone()
            print(f"   📊 City coverage: {coverage[0]}/{coverage[1]} cities have data")
            
            if coverage[0] < coverage[1]:
                print(f"   ⚠️  {coverage[1] - coverage[0]} cities missing data")
            else:
                print("   ✅ All cities have weather data")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"   ❌ Failed to check data quality: {e}")
            return True
    
    def run(self):
        """Run all health checks"""
        print("="*70)
        print("🏥 PIPELINE HEALTH CHECK")
        print("="*70)
        print(f"⏰ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        
        checks = [
            self.check_database_connection(),
            self.check_data_freshness(),
            self.check_pipeline_logs(),
            self.check_data_quality()
        ]
        
        print("\n" + "="*70)
        print("📊 HEALTH CHECK SUMMARY")
        print("="*70)
        
        if all(checks) and not self.issues:
            print("✅ All checks passed - Pipeline is healthy!")
            return 0
        else:
            print("⚠️  Issues detected:")
            for issue in self.issues:
                print(f"   • {issue}")
            return 1


def main():
    checker = PipelineHealthCheck()
    exit_code = checker.run()
    sys.exit(exit_code)


if __name__ == "__main__":
    main()