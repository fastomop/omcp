import ibis
import pandas as pd
from ibis.backends import BaseBackend

from typing import Dict, List, Mapping, Optional, Any, Tuple
import omcp.exceptions as ex

from functools import lru_cache
import os
import re
import threading
import time
import logging
from urllib.parse import urlparse, parse_qs, quote_plus

try:
    import databricks.sql as databricks_sql
    from ibis.backends.databricks import Backend as DatabricksBackend
    DATABRICKS_AVAILABLE = True
except ImportError:
    databricks_sql = None
    DatabricksBackend = None
    DATABRICKS_AVAILABLE = False

from omcp.sql_validator import SQLValidator
from omcp.transpiler import transpile_query

logger = logging.getLogger(__name__)


def connection_string_from_env(env: Optional[Mapping[str, str]] = None) -> str:
    """Build the connection string from the DB_* settings.

    `env` defaults to the process environment. A program that embeds OMCP as a
    library can pass its own mapping with the same keys.
    """
    env = os.environ if env is None else env
    db_type = env.get("DB_TYPE")
    read_only = str(env.get("DB_READ_ONLY", "false")).lower() == "true"

    if db_type == "duckdb":
        db_path = env.get("DB_PATH")
        if read_only:
            # Read-only mode also prevents file locking between processes
            return f"duckdb:///{db_path}?access_mode=read_only"
        return f"duckdb:///{db_path}"

    if db_type == "postgres":
        return (
            f"postgresql://{quote_plus(env.get('DB_USERNAME') or '')}:"
            f"{quote_plus(env.get('DB_PASSWORD') or '')}@{env.get('DB_HOST')}:"
            f"{env.get('DB_PORT')}/{env.get('DB_DATABASE')}"
        )

    if db_type == "databricks":
        return (
            f"databricks://?server_hostname={quote_plus(env.get('DB_HOST') or '')}"
            f"&http_path={quote_plus(env.get('DB_HTTP_PATH') or '')}"
            f"&access_token={quote_plus(env.get('DB_TOKEN') or '')}"
            f"&catalog={quote_plus(env.get('DB_CATALOG', 'hive_metastore'))}"
            f"&schema={quote_plus(env.get('DB_SCHEMA', 'default'))}"
        )

    if db_type == "mssql":
        # SQL Server through ODBC. Extra URL parameters are passed to the driver.
        odbc_options = {
            "driver": env.get("DB_DRIVER", "ODBC Driver 18 for SQL Server"),
            "Encrypt": env.get("DB_ENCRYPT", "yes"),
            "TrustServerCertificate": env.get("DB_TRUST_SERVER_CERTIFICATE", "no"),
        }
        if read_only:
            odbc_options["ApplicationIntent"] = "ReadOnly"
        return (
            f"mssql://{quote_plus(env.get('DB_USERNAME') or '')}:"
            f"{quote_plus(env.get('DB_PASSWORD') or '')}@{env.get('DB_HOST')}:"
            f"{env.get('DB_PORT', '1433')}/{env.get('DB_DATABASE')}?"
            + "&".join(f"{k}={quote_plus(v)}" for k, v in odbc_options.items())
        )

    raise ValueError(
        "Unsupported DB_TYPE. Must be 'duckdb', 'postgres', 'databricks' or 'mssql'."
    )


class OmopDatabase:
    """
    A class for interacting with an OMOP database using the Ibis framework.
    """

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "OmopDatabase":
        """Open the database described by the DB_* settings (see connection_string_from_env)."""
        env = os.environ if env is None else env
        return cls(
            connection_string=connection_string_from_env(env),
            cdm_schema=env.get("CDM_SCHEMA", "base"),
            vocab_schema=env.get("VOCAB_SCHEMA", "base"),
            read_only=str(env.get("DB_READ_ONLY", "false")).lower() == "true",
            allow_source_value_columns=str(env.get("ALLOW_SOURCE_VALUE_COLUMNS", "false")).lower() == "true",
        )

    def __init__(
        self,
        connection_string: str,
        read_only=True,
        cdm_schema: str = "cdm",
        vocab_schema: str = "vocab",
        allow_source_value_columns: bool = False,
        allowed_tables: Optional[List[str]] = None,
    ):
        """
        Initialize the database connection.

        Args:
            connection_string: SQL connection string for the database
            read_only: Flag to set the connection as read-only
            allow_source_values: Flag to allow source values
            allowed_tables: List of allowed tables for queries
        """

        # Thread-safe connection handling
        self._conn_lock = threading.RLock()
        self._conn = None
        self._last_connect_time = 0
        self._connect_retry_delay = 1.0  # Start with 1 second retry

        self.conn: BaseBackend | Any = None  # Keep for backwards compatibility
        self.supported_databases = [
            "duckdb",
            "postgres",
            "databricks",
            "mssql",
            # 'mysql',
            # 'sqlite',
            # 'clickhouse',
            # 'bigquery',
            # 'snowflake',
            # 'impala',
            # 'oracle'
        ]
        self.connection_string = connection_string
        self.read_only = read_only
        self.row_limit = 1000  # Default row limit for queries
        self.allowed_tables = allowed_tables or [
            "care_site",
            # "cdm_source",
            "concept",
            "concept_ancestor",
            "concept_class",
            "concept_relationship",
            "concept_synonym",
            # "condition_era",
            "condition_occurrence",
            # "cost",
            "death",
            # "device_exposure",
            "domain",
            # "dose_era",
            # "drug_era",
            "drug_exposure",
            # "drug_strength",
            # "episode",
            # "episode_event",
            # "fact_relationship",
            "image_occurrence",
            "image_feature",
            "location",
            "measurement",
            # "metadata",
            "note",
            "note_nlp",
            "observation",
            # "observation_period",
            # "payer_plan_period",
            "person",
            "procedure_occurrence",
            "provider",
            "relationship",
            "specimen",
            "visit_detail",
            "visit_occurrence",
            "vocabulary",
        ]

        self.allow_source_value_columns: bool = allow_source_value_columns

        self.sql_validator = SQLValidator(
            allow_source_value_columns=self.allow_source_value_columns,
            exclude_tables=None,
            exclude_columns=None,
        )
        self.cdm_schema = cdm_schema
        self.vocab_schema = vocab_schema

        # Determine database dialect from connection string
        self.target_dialect = self._get_dialect_from_connection_string(
            connection_string
        )

        # Try initial connection
        logger.info(f"Initializing connection to: {self._redacted(connection_string)}")
        try:
            # Check if the connection string starts with a supported prefix
            if not connection_string.startswith(tuple(self.supported_databases)):
                raise ValueError(
                    f"Unsupported database type in connection string: {connection_string}. Supported types are: {', '.join(self.supported_databases)}"
                )
            self._ensure_connected()
            # Set backwards compatible conn attribute
            self.conn = self._conn
        except Exception as e:
            raise ConnectionError(f"Failed to connect to database: {str(e)}")

    def _get_dialect_from_connection_string(self, connection_string: str) -> str:
        """
        Determine the SQL dialect from the connection string.

        Args:
            connection_string: Database connection string

        Returns:
            SQL dialect name (e.g., 'databricks', 'postgres', 'duckdb')
        """
        if connection_string.startswith("databricks://"):
            return "databricks"
        elif connection_string.startswith("postgres"):
            return "postgres"
        elif connection_string.startswith("duckdb://"):
            return "duckdb"
        elif connection_string.startswith("mssql://"):
            return "tsql"
        else:
            # Default to postgres for unknown dialects
            logger.warning(
                f"Unknown dialect for connection string: {connection_string}, defaulting to postgres"
            )
            return "postgres"

    def _ensure_connected(self):
        """Ensure we have a valid database connection."""
        with self._conn_lock:
            # Check if we need to reconnect
            if self._conn is None or not self._is_connection_alive():
                self._reconnect()
            # Update backwards compatible conn attribute
            self.conn = self._conn

    def _is_connection_alive(self) -> bool:
        """Check if the current connection is still alive."""
        if self._conn is None:
            return False

        try:
            # Try a simple query
            self._fetch("SELECT 1 AS ok")
            return True
        except Exception as e:
            logger.warning(f"Connection health check failed: {e}")
            return False

    def _reconnect(self):
        """Reconnect to the database with retry logic."""
        # Clean up old connection
        if self._conn:
            try:
                self._conn.disconnect()
            except Exception as disconnect_error:
                logger.warning(
                    f"Error disconnecting previous connection: {disconnect_error}"
                )
            self._conn = None

        # Retry connection with backoff
        max_retries = 3
        for attempt in range(max_retries):
            try:
                logger.info(
                    f"Connecting to database (attempt {attempt + 1}/{max_retries})..."
                )

                if not self.connection_string.startswith(
                    tuple(self.supported_databases)
                ):
                    raise ValueError(
                        f"Unsupported database type. Supported: {', '.join(self.supported_databases)}"
                    )

                # Special handling for DuckDB to avoid locks
                if self.connection_string.startswith("duckdb://"):
                    if (
                        self.read_only
                        and "?access_mode=read_only" not in self.connection_string
                    ):
                        # Add read-only parameter if not already present
                        connection_url = (
                            f"{self.connection_string}?access_mode=read_only"
                        )
                        logger.info(
                            "Using DuckDB read-only mode to prevent file locking"
                        )
                    else:
                        connection_url = self.connection_string
                    self._conn = ibis.connect(connection_url)
                    # DuckDB renders a progress bar to STDOUT for slow queries, but stdout is
                    # the MCP JSON-RPC channel: the bar's bytes corrupt the message framing and
                    # can swallow a tool response entirely. Silence it at the source.
                    try:
                        self._conn.raw_sql("SET enable_progress_bar=false")
                    except Exception as pb_error:  # non-fatal: never block a working connection
                        logger.warning(f"Could not disable DuckDB progress bar: {pb_error}")
                    # DuckDB defaults memory_limit to 80% of RAM (38 GiB on a 48 GB host) and
                    # lets temp spill fill 90% of the disk. With the embedding index and the
                    # agent stack sharing the machine that drives the box into swap and gets
                    # long runs OOM-killed. Cap both; override via env for a bigger host.
                    for setting, value in (
                        ("memory_limit", os.environ.get("DUCKDB_MEMORY_LIMIT", "8GB")),
                        ("max_temp_directory_size", os.environ.get("DUCKDB_MAX_TEMP_SIZE", "20GB")),
                    ):
                        try:
                            self._conn.raw_sql(f"SET {setting}='{value}'")
                            logger.info(f"DuckDB {setting} set to {value}")
                        except Exception as cfg_error:
                            logger.warning(f"Could not set DuckDB {setting}: {cfg_error}")
                elif self.connection_string.startswith("databricks://"):
                    # Special handling for Databricks Unity Catalog without CREATE VOLUME permissions
                    # Ibis attempts to create volumes during connection initialization, which requires
                    # CREATE VOLUME permissions. This workaround bypasses that requirement by:
                    # 1. Creating a raw databricks-sql connection (which works without volumes)
                    # 2. Temporarily patching ibis's _post_connect to skip volume creation
                    # 3. Wrapping the raw connection with ibis for compatibility

                    parsed = urlparse(self.connection_string)
                    params = parse_qs(parsed.query)

                    server_hostname = params.get("server_hostname", [None])[0]
                    http_path = params.get("http_path", [None])[0]
                    access_token = params.get("access_token", [None])[0]
                    catalog = params.get("catalog", ["hive_metastore"])[0]
                    schema = params.get("schema", ["default"])[0]

                    logger.info(
                        f"Connecting to Databricks at {server_hostname}, catalog={catalog}, schema={schema}"
                    )

                    raw_conn = databricks_sql.connect(
                        server_hostname=server_hostname,
                        http_path=http_path,
                        access_token=access_token,
                        catalog=catalog,
                        schema=schema,
                    )

                    # Temporarily disable volume creation during connection
                    original_post_connect = DatabricksBackend._post_connect
                    DatabricksBackend._post_connect = (
                        lambda self, memtable_volume=None: None
                    )

                    try:
                        self._conn = ibis.databricks.from_connection(raw_conn)
                    finally:
                        DatabricksBackend._post_connect = original_post_connect
                else:
                    self._conn = ibis.connect(self.connection_string)

                # Test the connection
                self._fetch("SELECT 1 AS ok")

                logger.info("Database connection established successfully")
                self._last_connect_time = time.time()
                self._connect_retry_delay = 1.0  # Reset retry delay
                return

            except Exception as e:
                logger.error(f"Connection attempt {attempt + 1} failed: {e}")
                if attempt < max_retries - 1:
                    time.sleep(self._connect_retry_delay)
                    self._connect_retry_delay = min(self._connect_retry_delay * 2, 10)
                else:
                    raise ConnectionError(
                        f"Failed to connect after {max_retries} attempts: {str(e)}"
                    )

    _UNSET = object()

    def _fetch_rows(self, sql: str, limit: Any = _UNSET) -> Tuple[List[str], List[Tuple]]:
        """Run one statement on the open connection; return column names and rows.

        The statement goes to the driver as written. Going through an ibis
        table expression instead would wrap it in an outer SELECT, which SQL
        Server rejects for queries that start with a CTE.

        `limit` (default: the row limit) bounds how many rows are read back,
        as a backstop for a query whose own cap could not be applied.
        """
        max_rows = self.row_limit if limit is self._UNSET else limit
        cursor = self._conn.raw_sql(sql)
        try:
            columns = [column[0] for column in cursor.description]
            rows = cursor.fetchall() if max_rows is None else cursor.fetchmany(max_rows)
        finally:
            # DuckDB hands back the connection itself: closing it would close the database.
            if cursor is not getattr(self._conn, "con", None):
                try:
                    cursor.close()
                except Exception as close_error:
                    logger.debug(f"Could not close cursor: {close_error}")
        return columns, [tuple(row) for row in rows]

    def _fetch(self, sql: str, limit: Any = _UNSET) -> pd.DataFrame:
        """Like _fetch_rows, as a DataFrame."""
        columns, rows = self._fetch_rows(sql, limit)
        return pd.DataFrame.from_records(rows, columns=columns)

    @staticmethod
    def _redacted(connection_string: str) -> str:
        """The connection string without its password or token, for logs."""
        redacted = re.sub(r"(://[^:/@]*):[^@]*@", r"\1:***@", connection_string)
        return re.sub(r"(access_token|password|pwd)=[^&]*", r"\1=***", redacted, flags=re.IGNORECASE)

    @lru_cache(maxsize=128)
    def get_information_schema(self) -> Dict[str, List[str]]:
        """Get the information schema of the database."""
        self._ensure_connected()

        try:
            with self._conn_lock:
                at = ",".join(f"'{i}'" for i in self.allowed_tables)
                # Upper-case catalog names and lower-cased comparisons: this
                # reads the same on engines that fold identifiers to lower
                # case, on ones that keep them as created (dbt on SQL Server
                # creates PERSON, not person) and under case-sensitive collations.
                schemas = ",".join(
                    f"'{name.lower()}'" for name in {self.cdm_schema, self.vocab_schema}
                )
                query = f"""
                SELECT TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name,
                       COLUMN_NAME AS column_name, DATA_TYPE AS data_type
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE LOWER(TABLE_NAME) IN ({at})
                AND LOWER(TABLE_SCHEMA) IN ({schemas})
                """
                # Add filtering for source_value columns if not allowed
                if not self.allow_source_value_columns:
                    query += " AND LOWER(COLUMN_NAME) NOT LIKE '%_source_value%'"

                return self._fetch(query, limit=None).to_csv(index=False)

        except Exception as e:
            # Clear connection on error
            self._conn = None
            self.conn = None
            raise ex.QueryError(f"Failed to get information schema: {str(e)}")

    @lru_cache(maxsize=128)
    def read_query(self, query: str) -> str:
        """
        Execute a read-only SQL query and return results as CSV

        Args:
            query: SQL query string

        Returns:
            CSV string representing query results
        """

        try:
            # Validate the SQL query first (no DB connection needed)
            errors = self.sql_validator.validate_sql(query)

            # DoNotDelete: Adding message and exceptions keywords to the exception group
            # results in `TypeError: BaseExceptionGroup.__new__() takes exactly 2 arguments (0 given)`
            if errors:
                raise ExceptionGroup(
                    "Query validation failed",
                    errors,
                )

            # Transpile query if needed (postgres -> databricks, etc.)
            # We assume Claude generates queries in postgres dialect by default
            source_dialect = "postgres"
            transpiled_query = query

            # This also puts the row cap into the query itself (see
            # transpiler.apply_row_limit), so it runs even when source and
            # target dialect are the same.
            logger.info(
                f"Transpiling query from {source_dialect} to {self.target_dialect}"
            )
            try:
                transpiled_query = transpile_query(
                    query, source_dialect, self.target_dialect, row_limit=self.row_limit
                )
                logger.debug(f"Original query: {query}")
                logger.debug(f"Transpiled query: {transpiled_query}")
            except Exception as transpile_error:
                logger.warning(
                    f"Transpilation failed: {transpile_error}, using original query"
                )
                # If transpilation fails, fall back to original query
                transpiled_query = query

            # Ensure connected
            self._ensure_connected()

            # Execute the validated and transpiled query
            with self._conn_lock:
                df = self._fetch(transpiled_query)
                # Convert dataframe to csv
                return df.to_csv(index=False)

        except ExceptionGroup:
            raise
        except Exception:
            # Clear connection on error
            self._conn = None
            self.conn = None

            # Try one more time after reconnecting
            try:
                self._ensure_connected()
                with self._conn_lock:
                    df = self._fetch(transpiled_query)
                    return df.to_csv(index=False)
            except Exception as retry_error:
                raise ex.QueryError(f"Failed to execute query: {str(retry_error)}")

    def run_trusted_query(self, query: str, source_dialect: str = "postgres") -> List[Tuple]:
        """Run SQL that the calling program built itself, and return all rows.

        For programs that use OMCP as their database layer, such as a cohort
        engine. Unlike read_query, which serves SQL written by a language model,
        this applies no table or column validation and no row cap. It is not
        exposed as an MCP tool. The connection stays read-only when it was
        opened that way.

        Args:
            query: one SELECT statement, written in `source_dialect`
            source_dialect: sqlglot name of the dialect the query is written in

        Returns:
            The result rows as tuples
        """
        sql = query
        if source_dialect != self.target_dialect:
            sql = transpile_query(query, source_dialect, self.target_dialect)
        for attempt in (1, 2):
            try:
                self._ensure_connected()
                with self._conn_lock:
                    _, rows = self._fetch_rows(sql, limit=None)
                return rows
            except Exception as error:
                # Drop the connection and try once more on a fresh one
                self._conn = None
                self.conn = None
                if attempt == 2:
                    raise ex.QueryError(f"Failed to execute query: {str(error)}")

    def __del__(self):
        """Clean up connection on deletion."""
        if self._conn:
            try:
                self._conn.disconnect()
                logger.debug("Database connection closed during cleanup")
            except Exception as cleanup_error:
                logger.warning(
                    f"Error closing connection during cleanup: {cleanup_error}"
                )
