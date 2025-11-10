"""
Database utilities for ETL pipeline.
Provides connection pooling, query execution helpers, and optimized database operations.
"""

import psycopg2
import psycopg2.pool
import psycopg2.extras
import logging
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Generator
from .config import config
from .exceptions import DatabaseError

logger = logging.getLogger(__name__)


class DatabaseConnectionPool:
    """PostgreSQL connection pool for optimized database operations."""

    def __init__(self, min_connections: int = 1, max_connections: int = 10):
        self.min_connections = min_connections
        self.max_connections = max_connections
        self._pool: Optional[psycopg2.pool.SimpleConnectionPool] = None

    def initialize(self):
        """Initialize the connection pool."""
        if self._pool is None:
            try:
                self._pool = psycopg2.pool.SimpleConnectionPool(
                    minconn=self.min_connections,
                    maxconn=self.max_connections,
                    host=config.database.host,
                    port=config.database.port,
                    dbname=config.database.name,
                    user=config.database.user,
                    password=config.database.password,
                    # Connection settings for better performance
                    application_name="wb_etl_pipeline",
                    options="-c statement_timeout=300000",  # 5 minutes timeout
                )
                logger.info(f"Database connection pool initialized with {self.min_connections}-{self.max_connections} connections")
            except Exception as e:
                logger.error(f"Failed to initialize connection pool: {str(e)}")
                raise DatabaseError(f"Connection pool initialization failed: {str(e)}", "pool_init")

    def close_all(self):
        """Close all connections in the pool."""
        if self._pool:
            self._pool.closeall()
            logger.info("Database connection pool closed")

    @contextmanager
    def get_connection(self) -> Generator[psycopg2.extensions.connection, None, None]:
        """Get a connection from the pool."""
        if not self._pool:
            self.initialize()

        conn = None
        try:
            conn = self._pool.getconn()
            yield conn
        except Exception as e:
            logger.error(f"Database connection error: {str(e)}")
            raise DatabaseError(f"Failed to get database connection: {str(e)}", "get_connection")
        finally:
            if conn:
                self._pool.putconn(conn)

    @contextmanager
    def get_cursor(self) -> Generator[psycopg2.extensions.cursor, None, None]:
        """Get a cursor from the pool."""
        with self.get_connection() as conn:
            cursor = None
            try:
                cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
                yield cursor
            except Exception as e:
                logger.error(f"Database cursor error: {str(e)}")
                raise DatabaseError(f"Failed to get database cursor: {str(e)}", "get_cursor")
            finally:
                if cursor:
                    cursor.close()


# Global connection pool instance
db_pool = DatabaseConnectionPool()


class DatabaseUtils:
    """Utility class for database operations."""

    @staticmethod
    def execute_query(
        query: str,
        params: Optional[tuple] = None,
        fetch: bool = False,
        fetch_one: bool = False,
        commit: bool = True
    ) -> Optional[Any]:
        """
        Execute a database query with proper error handling.

        Args:
            query: SQL query string
            params: Query parameters
            fetch: Whether to fetch results
            fetch_one: Whether to fetch only one result
            commit: Whether to commit the transaction

        Returns:
            Query results if fetch=True, None otherwise
        """
        with db_pool.get_cursor() as cursor:
            try:
                cursor.execute(query, params)

                if fetch_one:
                    result = cursor.fetchone()
                    return dict(result) if result else None
                elif fetch:
                    results = cursor.fetchall()
                    return [dict(row) for row in results]

                if commit:
                    cursor.connection.commit()

                return None

            except Exception as e:
                cursor.connection.rollback()
                logger.error(f"Query execution failed: {query}")
                logger.error(f"Parameters: {params}")
                logger.error(f"Error: {str(e)}")
                raise DatabaseError(
                    f"Query execution failed: {str(e)}",
                    operation="execute_query",
                    query=query[:100] + "..." if len(query) > 100 else query
                ) from e

    @staticmethod
    def bulk_insert(table: str, data: List[Dict[str, Any]], on_conflict: Optional[str] = None) -> int:
        """
        Perform bulk insert operation with optional conflict resolution.

        Args:
            table: Target table name
            data: List of dictionaries containing row data
            on_conflict: ON CONFLICT clause for UPSERT operations

        Returns:
            Number of inserted rows
        """
        if not data:
            return 0

        columns = list(data[0].keys())
        values_placeholders = ", ".join(["%s"] * len(columns))
        columns_str = ", ".join(columns)

        if on_conflict:
            query = f"""
                INSERT INTO {table} ({columns_str})
                VALUES ({values_placeholders})
                {on_conflict}
            """
        else:
            query = f"""
                INSERT INTO {table} ({columns_str})
                VALUES ({values_placeholders})
            """

        with db_pool.get_cursor() as cursor:
            try:
                # Prepare data for executemany
                values = [[row[col] for col in columns] for row in data]

                psycopg2.extras.execute_batch(cursor, query, values, page_size=1000)
                cursor.connection.commit()

                affected_rows = cursor.rowcount
                logger.info(f"Bulk inserted {affected_rows} rows into {table}")
                return affected_rows

            except Exception as e:
                cursor.connection.rollback()
                logger.error(f"Bulk insert failed for table {table}: {str(e)}")
                raise DatabaseError(
                    f"Bulk insert failed: {str(e)}",
                    operation="bulk_insert",
                    table=table
                ) from e

    @staticmethod
    def copy_from_csv(table: str, csv_data: str, columns: List[str], delimiter: str = '\t') -> int:
        """
        Copy data from CSV string to table using COPY command for maximum performance.

        Args:
            table: Target table name
            csv_data: CSV formatted string data
            columns: List of column names
            delimiter: CSV delimiter

        Returns:
            Number of copied rows
        """
        from io import StringIO

        columns_str = ", ".join(columns)
        copy_query = f"COPY {table} ({columns_str}) FROM STDIN WITH CSV DELIMITER '{delimiter}' NULL ''"

        with db_pool.get_cursor() as cursor:
            try:
                buffer = StringIO(csv_data)
                cursor.copy_expert(copy_query, buffer)
                cursor.connection.commit()

                affected_rows = cursor.rowcount
                logger.info(f"Copied {affected_rows} rows to {table} using COPY")
                return affected_rows

            except Exception as e:
                cursor.connection.rollback()
                logger.error(f"COPY operation failed for table {table}: {str(e)}")
                raise DatabaseError(
                    f"COPY operation failed: {str(e)}",
                    operation="copy_csv",
                    table=table
                ) from e

    @staticmethod
    def get_table_count(table: str, where_clause: Optional[str] = None) -> int:
        """Get row count from table with optional WHERE clause."""
        query = f"SELECT COUNT(*) FROM {table}"
        if where_clause:
            query += f" WHERE {where_clause}"

        result = DatabaseUtils.execute_query(query, fetch_one=True)
        return result['count'] if result else 0

    @staticmethod
    def table_exists(table: str) -> bool:
        """Check if table exists."""
        query = """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = 'public' AND table_name = %s
            )
        """
        result = DatabaseUtils.execute_query(query, (table,), fetch_one=True)
        return result['exists'] if result else False

    @staticmethod
    def get_column_names(table: str) -> List[str]:
        """Get column names for a table."""
        query = """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = %s
            ORDER BY ordinal_position
        """
        result = DatabaseUtils.execute_query(query, (table,), fetch=True)
        return [row['column_name'] for row in result] if result else []


def initialize_db_pool():
    """Initialize the global database connection pool."""
    db_pool.initialize()


def close_db_pool():
    """Close the global database connection pool."""
    db_pool.close_all()


