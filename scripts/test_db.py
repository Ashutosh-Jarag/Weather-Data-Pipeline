"""
Test Database Connection Script
Verifies PostgreSQL connectivity and table structure
"""

import psycopg2
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv('config/.env')

def test_connection():
    """Test basic database connection"""
    try:
        # Get credentials from .env
        conn = psycopg2.connect(
            host=os.getenv('DB_HOST'),
            port=os.getenv('DB_PORT'),
            database=os.getenv('DB_NAME'),
            user=os.getenv('DB_USER'),
            password=os.getenv('DB_PASSWORD')
        )
        
        print("✅ Database connection successful!")
        
        # Create cursor to execute queries
        cur = conn.cursor()
        
        # Test query: List all tables
        cur.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
            ORDER BY table_name;
        """)
        
        tables = cur.fetchall()
        print(f"\n📊 Found {len(tables)} tables:")
        for table in tables:
            print(f"   - {table[0]}")
        
        # Test query: Count rows in each table
        print("\n📈 Row counts:")
        for table in tables:
            table_name = table[0]
            cur.execute(f"SELECT COUNT(*) FROM {table_name};")
            count = cur.fetchone()[0]
            print(f"   - {table_name}: {count} rows")
        
        # Test query: Verify table structure
        print("\n🏗️  dim_cities structure:")
        cur.execute("""
            SELECT column_name, data_type 
            FROM information_schema.columns 
            WHERE table_name = 'dim_cities'
            ORDER BY ordinal_position;
        """)
        
        columns = cur.fetchall()
        for col in columns:
            print(f"   - {col[0]}: {col[1]}")
        
        # Close connections
        cur.close()
        conn.close()
        
        print("\n✅ All tests passed!")
        return True
        
    except psycopg2.Error as e:
        print(f"\n❌ Database connection failed!")
        print(f"Error: {e}")
        print("\nTroubleshooting:")
        print("1. Check if PostgreSQL is running: sudo systemctl status postgresql")
        print("2. Verify credentials in config/.env")
        print("3. Ensure database 'weather_db' exists")
        return False
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")
        return False

if __name__ == "__main__":
    print("="*50)
    print("Testing PostgreSQL Connection")
    print("="*50)
    test_connection()