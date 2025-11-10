"""
Data quality validation and profiling utilities.
Provides comprehensive data quality checks, schema validation, and data profiling.
"""

import pandas as pd
import numpy as np
import logging
from typing import Dict, List, Any, Optional, Tuple
from dataclasses import dataclass
from datetime import datetime, timedelta

from .exceptions import DataQualityError

logger = logging.getLogger(__name__)


@dataclass
class DataQualityResult:
    """Result of data quality check."""
    check_name: str
    passed: bool
    message: str
    details: Optional[Dict[str, Any]] = None
    severity: str = "ERROR"  # ERROR, WARNING, INFO


@dataclass
class DataProfile:
    """Data profile containing statistics and metadata."""
    row_count: int
    column_count: int
    columns: List[str]
    dtypes: Dict[str, str]
    missing_counts: Dict[str, int]
    missing_percentages: Dict[str, float]
    duplicate_count: int
    numeric_stats: Dict[str, Dict[str, float]]
    categorical_stats: Dict[str, Dict[str, Any]]
    datetime_columns: List[str]
    outliers: Dict[str, int]


class DataQualityChecker:
    """Comprehensive data quality checker with profiling capabilities."""

    def __init__(self, entity_name: str):
        self.entity_name = entity_name
        self.results: List[DataQualityResult] = []

    def check_dataframe(self, df: pd.DataFrame) -> bool:
        """
        Perform comprehensive data quality checks on DataFrame.

        Returns:
            True if all critical checks pass, False otherwise
        """
        self.results = []

        # Basic structure checks
        self._check_dataframe_structure(df)

        # Missing data checks
        self._check_missing_data(df)

        # Duplicate checks
        self._check_duplicates(df)

        # Data type validation
        self._check_data_types(df)

        # Business logic validation
        self._check_business_rules(df)

        # Outlier detection
        self._check_outliers(df)

        # Log results
        self._log_results()

        # Return overall result (fail if any ERROR severity check failed)
        return not any(result.passed is False and result.severity == "ERROR" for result in self.results)

    def profile_dataframe(self, df: pd.DataFrame) -> DataProfile:
        """Generate comprehensive data profile."""
        profile = DataProfile(
            row_count=len(df),
            column_count=len(df.columns),
            columns=list(df.columns),
            dtypes={col: str(df[col].dtype) for col in df.columns},
            missing_counts={},
            missing_percentages={},
            duplicate_count=0,
            numeric_stats={},
            categorical_stats={},
            datetime_columns=[],
            outliers={}
        )

        # Missing data statistics
        for col in df.columns:
            missing_count = df[col].isnull().sum()
            profile.missing_counts[col] = missing_count
            profile.missing_percentages[col] = (missing_count / len(df)) * 100 if len(df) > 0 else 0

        # Duplicate count
        profile.duplicate_count = df.duplicated().sum()

        # Numeric columns statistics
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        for col in numeric_cols:
            stats = df[col].describe()
            profile.numeric_stats[col] = {
                'count': stats['count'],
                'mean': stats['mean'],
                'std': stats['std'],
                'min': stats['min'],
                '25%': stats['25%'],
                '50%': stats['50%'],
                '75%': stats['75%'],
                'max': stats['max']
            }

        # Categorical columns statistics
        categorical_cols = df.select_dtypes(include=['object', 'category']).columns
        for col in categorical_cols:
            value_counts = df[col].value_counts()
            profile.categorical_stats[col] = {
                'unique_count': df[col].nunique(),
                'most_common': value_counts.head(5).to_dict(),
                'least_common': value_counts.tail(3).to_dict()
            }

        # DateTime columns
        datetime_cols = df.select_dtypes(include=['datetime']).columns
        profile.datetime_columns = list(datetime_cols)

        # Outlier detection (IQR method for numeric columns)
        for col in numeric_cols:
            if col in profile.numeric_stats:
                Q1 = profile.numeric_stats[col]['25%']
                Q3 = profile.numeric_stats[col]['75%']
                IQR = Q3 - Q1
                lower_bound = Q1 - 1.5 * IQR
                upper_bound = Q3 + 1.5 * IQR
                outliers = df[(df[col] < lower_bound) | (df[col] > upper_bound)]
                profile.outliers[col] = len(outliers)

        return profile

    def _check_dataframe_structure(self, df: pd.DataFrame):
        """Check basic DataFrame structure."""
        # Check if DataFrame is empty
        if df.empty:
            self.results.append(DataQualityResult(
                check_name="dataframe_not_empty",
                passed=False,
                message="DataFrame is empty",
                severity="ERROR"
            ))
            return

        # Check minimum row count (configurable per entity)
        min_rows = self._get_min_rows_threshold()
        if len(df) < min_rows:
            self.results.append(DataQualityResult(
                check_name="minimum_row_count",
                passed=False,
                message=f"DataFrame has {len(df)} rows, minimum required: {min_rows}",
                severity="WARNING",
                details={"actual_rows": len(df), "min_rows": min_rows}
            ))

    def _check_missing_data(self, df: pd.DataFrame):
        """Check for missing data in critical columns."""
        critical_columns = self._get_critical_columns()

        for col in critical_columns:
            if col not in df.columns:
                self.results.append(DataQualityResult(
                    check_name=f"column_exists_{col}",
                    passed=False,
                    message=f"Critical column '{col}' is missing",
                    severity="ERROR",
                    details={"column": col}
                ))
                continue

            missing_count = df[col].isnull().sum()
            missing_percentage = (missing_count / len(df)) * 100 if len(df) > 0 else 0

            # Check missing data threshold
            max_missing_pct = self._get_max_missing_percentage(col)
            if missing_percentage > max_missing_pct:
                self.results.append(DataQualityResult(
                    check_name=f"missing_data_{col}",
                    passed=False,
                    message=f"Column '{col}' has {missing_percentage:.2f}% missing data (max allowed: {max_missing_pct}%)",
                    severity="ERROR" if max_missing_pct == 0 else "WARNING",
                    details={
                        "column": col,
                        "missing_count": missing_count,
                        "missing_percentage": missing_percentage,
                        "max_allowed": max_missing_pct
                    }
                ))

    def _check_duplicates(self, df: pd.DataFrame):
        """Check for duplicate records."""
        duplicate_keys = self._get_duplicate_check_keys()

        for key_cols in duplicate_keys:
            available_cols = [col for col in key_cols if col in df.columns]
            if not available_cols:
                continue

            subset_duplicates = df.duplicated(subset=available_cols).sum()
            if subset_duplicates > 0:
                duplicate_pct = (subset_duplicates / len(df)) * 100
                self.results.append(DataQualityResult(
                    check_name=f"duplicates_{'_'.join(available_cols)}",
                    passed=False,
                    message=f"Found {subset_duplicates} duplicates ({duplicate_pct:.2f}%) on columns: {available_cols}",
                    severity="WARNING",  # Allow some duplicates in incremental loads
                    details={
                        "key_columns": available_cols,
                        "duplicate_count": subset_duplicates,
                        "duplicate_percentage": duplicate_pct
                    }
                ))

    def _check_data_types(self, df: pd.DataFrame):
        """Check data types and ranges."""
        type_checks = self._get_type_checks()

        for col, expected_type in type_checks.items():
            if col not in df.columns:
                continue

            if expected_type == "numeric" and not pd.api.types.is_numeric_dtype(df[col]):
                self.results.append(DataQualityResult(
                    check_name=f"data_type_{col}",
                    passed=False,
                    message=f"Column '{col}' should be numeric but is {df[col].dtype}",
                    severity="ERROR",
                    details={"column": col, "expected": expected_type, "actual": str(df[col].dtype)}
                ))

            elif expected_type == "datetime" and not pd.api.types.is_datetime64_dtype(df[col]):
                self.results.append(DataQualityResult(
                    check_name=f"data_type_{col}",
                    passed=False,
                    message=f"Column '{col}' should be datetime but is {df[col].dtype}",
                    severity="ERROR",
                    details={"column": col, "expected": expected_type, "actual": str(df[col].dtype)}
                ))

    def _check_business_rules(self, df: pd.DataFrame):
        """Check business logic rules."""
        rules = self._get_business_rules()

        for rule_name, rule_func in rules.items():
            try:
                passed, message, details = rule_func(df)
                self.results.append(DataQualityResult(
                    check_name=f"business_rule_{rule_name}",
                    passed=passed,
                    message=message,
                    severity="ERROR" if not passed else "INFO",
                    details=details
                ))
            except Exception as e:
                self.results.append(DataQualityResult(
                    check_name=f"business_rule_{rule_name}",
                    passed=False,
                    message=f"Business rule check failed: {str(e)}",
                    severity="ERROR",
                    details={"error": str(e)}
                ))

    def _check_outliers(self, df: pd.DataFrame):
        """Check for outliers in numeric columns."""
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        outlier_threshold = self._get_outlier_threshold()

        for col in numeric_cols:
            if df[col].isnull().all():
                continue

            # IQR method for outlier detection
            Q1 = df[col].quantile(0.25)
            Q3 = df[col].quantile(0.75)
            IQR = Q3 - Q1
            lower_bound = Q1 - 1.5 * IQR
            upper_bound = Q3 + 1.5 * IQR

            outliers = df[(df[col] < lower_bound) | (df[col] > upper_bound)]
            outlier_count = len(outliers)
            outlier_pct = (outlier_count / len(df)) * 100 if len(df) > 0 else 0

            if outlier_pct > outlier_threshold:
                self.results.append(DataQualityResult(
                    check_name=f"outliers_{col}",
                    passed=False,
                    message=f"Column '{col}' has {outlier_count} outliers ({outlier_pct:.2f}%)",
                    severity="WARNING",
                    details={
                        "column": col,
                        "outlier_count": outlier_count,
                        "outlier_percentage": outlier_pct,
                        "lower_bound": lower_bound,
                        "upper_bound": upper_bound
                    }
                ))

    def _log_results(self):
        """Log all quality check results."""
        logger.info(f"Data quality check results for {self.entity_name}:")

        for result in self.results:
            if result.passed:
                logger.info(f"✓ {result.check_name}: {result.message}")
            else:
                log_func = logger.error if result.severity == "ERROR" else logger.warning
                log_func(f"✗ {result.check_name}: {result.message}")

    # Entity-specific configuration methods

    def _get_critical_columns(self) -> List[str]:
        """Get list of critical columns that must not be null."""
        entity_configs = {
            "sales": ["sale_ts", "nm_id", "warehouse_name", "quantity", "total_price", "for_pay"],
            "stocks": ["supplier_article", "nm_id", "warehouse_name", "quantity"],
            "orders": ["date_created", "nm_id", "warehouse_name", "quantity"],
            "returns": ["date", "nm_id", "warehouse_name", "quantity"],
            "funnel": ["date", "nm_id", "views", "carts", "orders"]
        }
        return entity_configs.get(self.entity_name, [])

    def _get_max_missing_percentage(self, column: str) -> float:
        """Get maximum allowed missing percentage for a column."""
        # Critical columns should have 0% missing data
        critical_cols = self._get_critical_columns()
        return 0.0 if column in critical_cols else 5.0

    def _get_duplicate_check_keys(self) -> List[List[str]]:
        """Get column combinations to check for duplicates."""
        entity_keys = {
            "sales": [["sale_ts", "nm_id", "warehouse_name", "supplier_article"]],
            "stocks": [["supplier_article", "warehouse_name", "last_change_date"]],
            "orders": [["date_created", "nm_id", "warehouse_name"]],
            "returns": [["date", "nm_id", "warehouse_name"]],
            "funnel": [["date", "nm_id"]]
        }
        return entity_keys.get(self.entity_name, [])

    def _get_type_checks(self) -> Dict[str, str]:
        """Get expected data types for columns."""
        entity_types = {
            "sales": {
                "quantity": "numeric",
                "total_price": "numeric",
                "for_pay": "numeric",
                "nm_id": "numeric"
            },
            "stocks": {
                "quantity": "numeric",
                "price": "numeric",
                "discount": "numeric"
            },
            "orders": {
                "quantity": "numeric"
            },
            "returns": {
                "quantity": "numeric"
            }
        }
        return entity_types.get(self.entity_name, {})

    def _get_business_rules(self) -> Dict[str, callable]:
        """Get business rule validation functions."""
        def sales_positive_values(df):
            """Check that sales values are non-negative."""
            violations = (df["quantity"] < 0).sum() + (df["total_price"] < 0).sum() + (df["for_pay"] < 0).sum()
            return violations == 0, f"Found {violations} records with negative sales values", {"violations": violations}

        def stocks_reasonable_quantity(df):
            """Check that stock quantities are reasonable."""
            if "quantity" in df.columns:
                negative_qty = (df["quantity"] < 0).sum()
                return negative_qty == 0, f"Found {negative_qty} records with negative stock quantities", {"negative_qty": negative_qty}
            return True, "No quantity column to check", {}

        entity_rules = {
            "sales": {"positive_values": sales_positive_values},
            "stocks": {"reasonable_quantity": stocks_reasonable_quantity},
            "orders": {},
            "returns": {},
            "funnel": {}
        }
        return entity_rules.get(self.entity_name, {})

    def _get_min_rows_threshold(self) -> int:
        """Get minimum row count threshold."""
        return 0  # Allow empty datasets for now

    def _get_outlier_threshold(self) -> float:
        """Get outlier percentage threshold."""
        return 5.0  # 5% outliers allowed


def validate_data_quality(entity_name: str, df: pd.DataFrame) -> Tuple[bool, List[DataQualityResult]]:
    """
    Validate data quality for a given entity.

    Returns:
        Tuple of (passed: bool, results: List[DataQualityResult])
    """
    checker = DataQualityChecker(entity_name)
    passed = checker.check_dataframe(df)
    return passed, checker.results


def profile_data(entity_name: str, df: pd.DataFrame) -> DataProfile:
    """Generate data profile for a given entity."""
    checker = DataQualityChecker(entity_name)
    return checker.profile_dataframe(df)


