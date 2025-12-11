"""
Simple Static Weather Dashboard
Generates HTML report with charts
"""

import pandas as pd
import psycopg2
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import os
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv('config/.env')

DB_CONFIG = {
    'host': os.getenv('DB_HOST'),
    'port': os.getenv('DB_PORT'),
    'database': os.getenv('DB_NAME'),
    'user': os.getenv('DB_USER'),
    'password': os.getenv('DB_PASSWORD')
}

def fetch_data(days=7):
    """Fetch weather data"""
    conn = psycopg2.connect(**DB_CONFIG)
    
    query = """
        SELECT 
            c.city_name,
            c.country,
            w.timestamp,
            w.temperature,
            w.humidity,
            w.wind_speed,
            w.weather_main,
            w.weather_description
        FROM fact_weather w
        JOIN dim_cities c ON w.city_id = c.city_id
        WHERE w.timestamp >= %s
        ORDER BY w.timestamp
    """
    
    start_date = datetime.now() - timedelta(days=days)
    df = pd.read_sql_query(query, conn, params=(start_date,))
    conn.close()
    
    return df

def create_dashboard():
    """Generate complete dashboard"""
    
    print("📊 Generating Weather Dashboard...")
    
    # Fetch data
    df = fetch_data(days=7)
    
    if df.empty:
        print("❌ No data available")
        return
    
    # Create subplots
    fig = make_subplots(
        rows=2, cols=2,
        subplot_titles=('Temperature Trends', 'City Comparison',
                       'Humidity Distribution', 'Weather Conditions'),
        specs=[[{'type': 'scatter'}, {'type': 'bar'}],
               [{'type': 'box'}, {'type': 'pie'}]]
    )
    
    # 1. Temperature trends
    for city in df['city_name'].unique():
        city_data = df[df['city_name'] == city]
        fig.add_trace(
            go.Scatter(x=city_data['timestamp'], y=city_data['temperature'],
                      mode='lines+markers', name=city),
            row=1, col=1
        )
    
    # 2. City comparison (average temperature)
    avg_temps = df.groupby('city_name')['temperature'].mean().sort_values()
    fig.add_trace(
        go.Bar(x=avg_temps.index, y=avg_temps.values, showlegend=False),
        row=1, col=2
    )
    
    # 3. Humidity distribution
    for city in df['city_name'].unique():
        city_data = df[df['city_name'] == city]
        fig.add_trace(
            go.Box(y=city_data['humidity'], name=city, showlegend=False),
            row=2, col=1
        )
    
    # 4. Weather conditions pie chart
    weather_counts = df['weather_main'].value_counts()
    fig.add_trace(
        go.Pie(labels=weather_counts.index, values=weather_counts.values, showlegend=False),
        row=2, col=2
    )
    
    # Update layout
    fig.update_layout(
        height=800,
        title_text=f"Weather Dashboard - Last 7 Days (Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')})",
        showlegend=True
    )
    
    fig.update_xaxes(title_text="Time", row=1, col=1)
    fig.update_yaxes(title_text="Temperature (°C)", row=1, col=1)
    fig.update_xaxes(title_text="City", row=1, col=2)
    fig.update_yaxes(title_text="Avg Temperature (°C)", row=1, col=2)
    fig.update_xaxes(title_text="City", row=2, col=1)
    fig.update_yaxes(title_text="Humidity (%)", row=2, col=1)
    
    # Save to HTML
    output_file = 'dashboard/weather_report.html'
    fig.write_html(output_file)
    
    print(f"✅ Dashboard saved to: {output_file}")
    print(f"📊 Open in browser: file://{os.path.abspath(output_file)}")
    
    # Print summary statistics
    print("\n📈 Summary Statistics:")
    print("="*50)
    
    for city in df['city_name'].unique():
        city_data = df[df['city_name'] == city]
        print(f"\n{city}:")
        print(f"  Avg Temp: {city_data['temperature'].mean():.1f}°C")
        print(f"  Min Temp: {city_data['temperature'].min():.1f}°C")
        print(f"  Max Temp: {city_data['temperature'].max():.1f}°C")
        print(f"  Avg Humidity: {city_data['humidity'].mean():.0f}%")

if __name__ == "__main__":
    create_dashboard()