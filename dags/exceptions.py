"""
Custom exceptions for ETL pipeline.
Provides specific exception types for better error handling and debugging.
"""

from typing import Dict, Any, Optional


class ETLError(Exception):
    """Base exception for ETL operations."""

    def __init__(self, message: str, details: Optional[Dict[str, Any]] = None):
        self.message = message
        self.details = details or {}
        super().__init__(self.message)


class APIError(ETLError):
    """Exception raised for API-related errors."""

    def __init__(self, message: str, status_code: Optional[int] = None, response_data: Optional[Any] = None):
        super().__init__(message, {
            "status_code": status_code,
            "response_data": response_data,
            "error_type": "api_error"
        })
        self.status_code = status_code
        self.response_data = response_data


class DatabaseError(ETLError):
    """Exception raised for database-related errors."""

    def __init__(self, message: str, operation: str, table: Optional[str] = None, query: Optional[str] = None):
        super().__init__(message, {
            "operation": operation,
            "table": table,
            "query": query,
            "error_type": "database_error"
        })
        self.operation = operation
        self.table = table
        self.query = query


class DataQualityError(ETLError):
    """Exception raised for data quality validation failures."""

    def __init__(self, message: str, check_name: str, entity: str, failed_records: Optional[int] = None):
        super().__init__(message, {
            "check_name": check_name,
            "entity": entity,
            "failed_records": failed_records,
            "error_type": "data_quality_error"
        })
        self.check_name = check_name
        self.entity = entity
        self.failed_records = failed_records


class ConfigurationError(ETLError):
    """Exception raised for configuration-related errors."""

    def __init__(self, message: str, config_key: Optional[str] = None, expected_value: Optional[Any] = None):
        super().__init__(message, {
            "config_key": config_key,
            "expected_value": expected_value,
            "error_type": "configuration_error"
        })
        self.config_key = config_key
        self.expected_value = expected_value


class ExtractionError(ETLError):
    """Exception raised during data extraction phase."""

    def __init__(self, message: str, source: str, date_from: Optional[str] = None, retry_count: Optional[int] = None):
        super().__init__(message, {
            "source": source,
            "date_from": date_from,
            "retry_count": retry_count,
            "error_type": "extraction_error"
        })
        self.source = source
        self.date_from = date_from
        self.retry_count = retry_count


class TransformationError(ETLError):
    """Exception raised during data transformation phase."""

    def __init__(self, message: str, entity: str, raw_records_count: Optional[int] = None, transform_step: Optional[str] = None):
        super().__init__(message, {
            "entity": entity,
            "raw_records_count": raw_records_count,
            "transform_step": transform_step,
            "error_type": "transformation_error"
        })
        self.entity = entity
        self.raw_records_count = raw_records_count
        self.transform_step = transform_step


class LoadingError(ETLError):
    """Exception raised during data loading phase."""

    def __init__(self, message: str, target_table: str, records_count: Optional[int] = None, operation: Optional[str] = None):
        super().__init__(message, {
            "target_table": target_table,
            "records_count": records_count,
            "operation": operation,
            "error_type": "loading_error"
        })
        self.target_table = target_table
        self.records_count = records_count
        self.operation = operation


class ValidationError(ETLError):
    """Exception raised for data validation failures."""

    def __init__(self, message: str, field: str, value: Any, expected_type: Optional[str] = None):
        super().__init__(message, {
            "field": field,
            "value": value,
            "expected_type": expected_type,
            "error_type": "validation_error"
        })
        self.field = field
        self.value = value
        self.expected_type = expected_type


