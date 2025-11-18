import pandas as pd
import requests
import os
from datetime import datetime, timedelta

def fetch_sales(date_from=None):
    """Извлечение данных о продажах из WB API"""
    if date_from is None:
        date_from = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%dT00:00:00")
    
    token = os.getenv("WB_API_TOKEN")
    url = "https://statistics-api.wildberries.ru/api/v1/supplier/sales"
    params = {"dateFrom": date_from, "flag": 1}
    
    response = requests.get(url, headers={"Authorization": token}, params=params, timeout=60)
    response.raise_for_status()
    return response.json()

def calculate_funnel(raw_data):
    """Расчет метрик воронки"""
    df = pd.DataFrame(raw_data)
    
    return {
        'date': datetime.now().strftime('%Y-%m-%d'),
        'total_orders': len(df),
        'total_revenue': (df['price'] * df['quantity']).sum(),
        'avg_order_value': (df['price'] * df['quantity']).mean(),
        'unique_products': df['nm_id'].nunique(),
        'total_quantity': df['quantity'].sum(),
        'conversion_rate': len(df) / df['quantity'].sum() if len(df) > 0 else 0
    }

def run_funnel_etl():
    """Полный ETL процесс для воронки"""
    print("🔄 Запуск ETL для воронки...")
    
    # EXTRACT
    sales_data = fetch_sales()
    print(f"📥 Получено {len(sales_data)} продаж")
    
    # TRANSFORM
    funnel_metrics = calculate_funnel(sales_data)
    print("📊 Рассчитаны метрики воронки")
    
    # LOAD (заглушка - потом добавим реальную загрузку в БД)
    print(f"✅ Готово! Метрики: {funnel_metrics}")
    return funnel_metrics
