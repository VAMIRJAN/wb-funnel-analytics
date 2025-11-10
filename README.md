# Wildberries Analytics ETL Platform

Автоматизированная платформа сбора, обработки и анализа данных с маркетплейса Wildberries для бизнес-аналитики.

## 🚀 Быстрый старт

### 1. Клонирование и настройка
```bash
git clone <your-repo-url>
cd One_drop_WB

# Настройка переменных окружения
cp .env.example .env
# Отредактируйте .env файл, добавив ваш WB_API_TOKEN
```

### 2. Запуск инфраструктуры
```bash
# Запуск всех сервисов
docker-compose up -d

# Проверить статус
docker-compose ps
```

### 3. Инициализация базы данных
```bash
# Подождать пока PostgreSQL запустится (1-2 минуты)
# Запустить SQL скрипты по порядку:
docker-compose exec db psql -U airflow -d wb -f /sql/00_schemas.sql
docker-compose exec db psql -U airflow -d wb -f /sql/10_raw_tables.sql
docker-compose exec db psql -U airflow -d wb -f /sql/15_stage_tables.sql
docker-compose exec db psql -U airflow -d wb -f /sql/20_stage_views.sql
docker-compose exec db psql -U airflow -d wb -f /sql/30_mart_tables.sql
```

### 4. Доступ к интерфейсам
- **Airflow UI**: http://localhost:8080 (admin/admin)
- **Metabase**: http://localhost:3000
- **PgAdmin**: http://localhost:5050 (admin@wb-analytics.com/admin123)

### 5. Запуск ETL пайплайнов
```bash
# В Airflow UI включить DAG'и и запустить вручную
# Или через командную строку:
docker-compose exec airflow-scheduler airflow dags trigger wb_sales_daily_etl
```

## 📋 Архитектура

### ETL Pipeline
```
WB API → Raw Layer → Transform → Stage Layer → Quality Check → Mart Layer → BI
```

### Доступные DAG'и
- `wb_sales_daily_etl` - Продажи
- `wb_stocks_daily_etl` - Остатки
- `wb_orders_daily_etl` - Заказы
- `wb_returns_daily_etl` - Возвраты
- `wb_funnel_daily_etl` - Воронка продаж

## 🗄️ Слои данных

### Raw Layer
Хранение оригинальных JSON данных из API для аудита.

### Stage Layer
Очищенные и нормализованные данные с проверками качества.

### Mart Layer
Агрегированные данные для аналитики и отчетов.

## 🧪 Тестирование

```bash
# Запуск всех тестов
pytest tests/

# С проверкой покрытия
pytest tests/ --cov=dags --cov=etl --cov-report=html
```

## 🔧 Конфигурация

### Переменные окружения (.env)
```bash
# Database
DB_HOST=db
DB_PORT=5432
DB_NAME=wb
DB_USER=airflow
DB_PASSWORD=airflow123

# Wildberries API
WB_API_TOKEN=your_token_here
```

### Настройки DAG'ов
Расположение: `dags/config.py`
- **Расписание**: Ежедневно в 08:00 UTC
- **Повторы**: 2 попытки с экспоненциальной задержкой
- **Таймауты**: Автоматическая обработка rate limits

## 📊 Доступные аналитики

### Продажи
- Выручка по товарам и складам
- Динамика продаж
- Средний чек

### Остатки
- Уровни запасов по складам
- Анализ оборачиваемости
- Прогноз дефицита

### Воронка продаж
- Просмотры → Корзина → Заказы → Выкупы
- Конверсионные ставки

## 🐳 Docker сервисы

| Сервис | Порт | Назначение |
|--------|------|------------|
| PostgreSQL | 5432 | База данных |
| Airflow Webserver | 8080 | Оркестрация ETL |
| Airflow Scheduler | - | Планировщик задач |
| Metabase | 3000 | BI дашборды |
| PgAdmin | 5050 | Администрирование БД |

## 🔍 Мониторинг и отладка

### Логи Airflow
```bash
docker-compose logs airflow-webserver
docker-compose logs airflow-scheduler
```

### Логи базы данных
```bash
docker-compose logs db
```

### Проверка здоровья
```bash
docker-compose ps
```

## 🤝 Разработка

### Добавление нового источника данных
1. Создать класс-наследник `BaseETLDAG`
2. Реализовать методы `extract_data`, `transform_data`, etc.
3. Добавить конфигурацию в `config.py`
4. Создать SQL таблицы

### Качество кода
```bash
# Линтинг
flake8 dags/ etl/ tests/

# Форматирование
black dags/ etl/ tests/
isort dags/ etl/ tests/

# Типизация
mypy dags/ etl/
```

## 📈 Масштабирование

### Для больших объемов данных
- Переход на Apache Spark для трансформаций
- Партиционирование таблиц
- Кэширование результатов

### Production deployment
- Kubernetes вместо Docker Compose
- Managed PostgreSQL
- AWS MWAA для Airflow

## 📞 Поддержка

При возникновении проблем:
1. Проверьте логи контейнеров
2. Убедитесь в корректности `.env` файла
3. Проверьте доступность WB API

## 📝 Лицензия

MIT License
