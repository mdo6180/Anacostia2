from collections.abc import Generator
import json
import sqlite3
from contextlib import contextmanager
import logging
from pathlib import Path

from anacostia.utils.logging import log
from anacostia.utils.types import JsonDict, Artifact

sql = str   # alias of the str type for syntax highlighting using the Python Inline Source Syntax Highlighting extension by Sam Willis in VSCode.



class ConnectionManager:
    def __init__(self, db_path: str, logger: logging.Logger = None) -> None:
        self.connection = sqlite3.connect(
            db_path, 
            check_same_thread=False, 
            timeout=5.0,                            # wait up to 5 seconds for lock
            isolation_level=None,                   # autocommit mode
            detect_types=sqlite3.PARSE_DECLTYPES
        )
        self.connection.execute("PRAGMA journal_mode=WAL;")
        self.connection.execute("PRAGMA synchronous=NORMAL;")
        self.connection.execute("PRAGMA busy_timeout=5000;")

        self.db_path = db_path
        self.logger = logger
    
    def close(self) -> None:
        self.connection.close()
    
    @contextmanager
    def read_cursor(self):
        """
        Read-only cursor. No commit, no rollback.
        """
        cur = self.connection.cursor()
        try:
            yield cur
        finally:
            cur.close()

    @contextmanager
    def write_cursor(self):
        """
        Write cursor. Commits on success, rolls back on error.
        """
        cur = self.connection.cursor()
        try:
            yield cur
            self.connection.commit()
        except Exception:
            self.connection.rollback()
            raise
        finally:
            cur.close()
    
    def create_global_tables(self) -> None:
        with self.write_cursor() as cursor:
            query: sql = f"""
                CREATE TABLE IF NOT EXISTS nodes (
                    node_name TEXT,
                    node_type TEXT,
                    pipeline_name TEXT,
                    predecessor_name TEXT DEFAULT NULL,
                    predecessor_type TEXT DEFAULT NULL,
                    successor_name TEXT DEFAULT NULL,
                    successor_type TEXT DEFAULT NULL,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (node_name, pipeline_name)
                );
            """
            cursor.execute(query)

            query: sql = f"""
                CREATE TABLE IF NOT EXISTS artifact_usage_events (
                    artifact_hash TEXT,
                    node_name TEXT,
                    pipeline_name TEXT,
                    run_id INTEGER DEFAULT NULL,
                    state TEXT CHECK (state IN ('created', 'committed', 'detected', 'primed', 'using', 'used', 'ignored', 'sent', 'received', 'packaged', 'unpackaged', 'deleted')) NOT NULL,
                    details TEXT DEFAULT NULL CHECK (details IS NULL OR json_valid(details)),
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
                );
            """
            cursor.execute(query)

            query: sql = f"""
                CREATE TABLE IF NOT EXISTS provenance_graph (
                    predecessor_name TEXT DEFAULT NULL,
                    predecessor_type TEXT DEFAULT NULL,
                    successor_name TEXT DEFAULT NULL,
                    successor_type TEXT DEFAULT NULL,
                    artifact_location TEXT DEFAULT NULL CHECK (artifact_location IS NULL OR json_valid(artifact_location)),
                    artifact_hash TEXT DEFAULT NULL,
                    run_id INTEGER,
                    details TEXT DEFAULT NULL CHECK (details IS NULL OR json_valid(details))
                );
                """
            cursor.execute(query)

            query: sql = f"""
                CREATE TABLE IF NOT EXISTS run_events (
                    node_name TEXT,
                    run_id INTEGER,
                    timestamp DATETIME,
                    event_type TEXT NOT NULL CHECK (event_type IN ('start', 'end', 'error', 'restart')),
                    PRIMARY KEY (node_name, run_id, event_type)
                );
            """
            cursor.execute(query)

            query: sql = f"""
                CREATE TABLE IF NOT EXISTS chunks (
                    chunk_hash TEXT PRIMARY KEY,
                    chunk_manifest_hash TEXT NOT NULL,
                    transfer_id TEXT,
                    state TEXT CHECK (state IN ('created', 'sent', 'received', 'packaged', 'unpackaged', 'deleted')) NOT NULL,
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
                );
            """
            cursor.execute(query)

    def insert_chunk_event(self, chunk_hash: str, chunk_manifest_hash: str, transfer_id: str, state: str) -> None:
        if state not in ['created', 'sent', 'received', 'packaged', 'unpackaged', 'deleted']:
            raise Exception(f"State {state} must be one of these values: 'created', 'sent', 'received', 'packaged', 'unpackaged', 'deleted'")

        with self.write_cursor() as cursor:
            query: sql = f"""
                INSERT OR REPLACE INTO chunks (chunk_hash, chunk_manifest_hash, transfer_id, state) 
                VALUES (?, ?, ?, ?);
            """
            cursor.execute(query, (chunk_hash, chunk_manifest_hash, transfer_id, state))

    def insert_node(self, node_name: str, node_type: str, pipeline_name: str, predecessor_name: str = None, predecessor_type: str = None, successor_name: str = None, successor_type: str = None) -> None:
        with self.write_cursor() as cursor:
            query: sql = f"""
                INSERT OR IGNORE INTO nodes (node_name, node_type, pipeline_name, predecessor_name, predecessor_type, successor_name, successor_type) VALUES (?, ?, ?, ?, ?, ?, ?);
            """
            cursor.execute(query, (node_name, node_type, pipeline_name, predecessor_name, predecessor_type, successor_name, successor_type))
        
    def insert_run_event(self, artifact_hash: str, node_name: str, pipeline_name: str, state: str, run_id: int = None, details: JsonDict = None) -> None:
        if state not in ['created', 'committed', 'detected', 'primed', 'using', 'used', 'ignored', 'sent', 'received', 'packaged', 'unpackaged', 'deleted']:
            raise Exception(f"State {state} must be one of these values: 'created', 'committed', 'detected', 'primed', 'using', 'used', 'ignored', 'sent', 'received', 'packaged', 'unpackaged', 'deleted'")

        with self.write_cursor() as cursor:
            query: sql = f"""
                INSERT OR IGNORE INTO artifact_usage_events 
                (artifact_hash, node_name, pipeline_name, run_id, state, details) 
                VALUES (?, ?, ?, ?, ?, ?);
            """

            if details is not None:
                details = json.dumps(details)
            
            cursor.execute(query, (artifact_hash, node_name, pipeline_name, run_id, state, details))
    
    def start_run(self, node_name: str, run_id: int) -> int:
        try:
            with self.write_cursor() as cursor:
                query: sql = """
                    INSERT INTO run_events 
                    (node_name, run_id, timestamp, event_type)
                    VALUES (?, ?, CURRENT_TIMESTAMP, 'start');
                """
                cursor.execute(query, (node_name, run_id))
                return run_id
    
        except sqlite3.IntegrityError as e:
            # Run already started, ignore
            if "UNIQUE constraint failed" in str(e):
                log(f"Run {run_id} for node '{node_name}' already started. Ignoring duplicate start.", level="warning", logger=self.logger)
                return -1

    def end_run(self, node_name: str, run_id: int) -> int:
        with self.write_cursor() as cursor:
            try:
                query: sql = """
                    INSERT INTO run_events 
                    (node_name, run_id, timestamp, event_type)
                    VALUES (?, ?, CURRENT_TIMESTAMP, 'end');
                """
                cursor.execute(query, (node_name, run_id))
                return run_id
            
            except sqlite3.IntegrityError as e:
                if "UNIQUE constraint failed" in str(e):
                    # Run already ended, ignore
                    log(f"Run {run_id} for node '{node_name}' already ended. Ignoring duplicate end.", level="warning", logger=self.logger)
                    return -1
    
    def run_ended(self, node_name: str, run_id: int) -> bool:
        with self.read_cursor() as cursor:
            query: sql = """
                SELECT 1 FROM run_events WHERE node_name = ? AND run_id = ? AND event_type = 'end' LIMIT 1;
            """
            cursor.execute(query, (node_name, run_id))
            return cursor.fetchone() is not None
    
    def resume_run(self, node_name: str, run_id: int) -> None:
        with self.write_cursor() as cursor:
            query: sql = """
                INSERT INTO run_events 
                (node_name, run_id, timestamp, event_type)
                VALUES (?, ?, CURRENT_TIMESTAMP, 'restart');
            """
            cursor.execute(query, (node_name, run_id))

    def get_latest_run_id(self, node_name: str) -> int:
        with self.read_cursor() as cursor:
            query: sql = """
                SELECT MAX(run_id) FROM run_events WHERE node_name = ?;
            """
            cursor.execute(query, (node_name,))
            result = cursor.fetchone()
            if result and result[0] is not None:
                # if there is at least one run, return the latest run_id
                return result[0]
            else:
                # no runs found, return -1
                return -1
    
    def add_provenance_edge(
        self, 
        predecessor_name: str, predecessor_type: str, 
        successor_name: str, successor_type: str, 
        artifact_location: JsonDict,
        artifact_hash: str, 
        run_id: int = None
    ) -> None:
        with self.write_cursor() as cursor:
            query: sql = f"""
                INSERT OR IGNORE INTO provenance_graph (
                    predecessor_name, predecessor_type,
                    successor_name, successor_type, 
                    artifact_location,
                    artifact_hash, 
                    run_id
                ) 
                VALUES (?, ?, ?, ?, ?, ?, ?);
            """
            cursor.execute(query, 
                (
                    predecessor_name, predecessor_type, 
                    successor_name, successor_type, 
                    json.dumps(artifact_location),
                    artifact_hash, 
                    run_id
                )
            )
    
    def copy_database(self, destination: Path) -> None:
        with sqlite3.connect(destination) as destination_conn:
            self.connection.backup(destination_conn)

    
class AttachedConnectionManager:

    def __init__(self, db_path: Path, logger: logging.Logger | None = None) -> None:

        self.db_path = db_path
        self.logger = logger

        self.connection = sqlite3.connect(
            str(self.db_path),
            check_same_thread=False,
            timeout=5.0,
            isolation_level=None,
            detect_types=sqlite3.PARSE_DECLTYPES
        )

        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=NORMAL")
        self.connection.execute("PRAGMA busy_timeout=5000")

    def __enter__(self) -> "AttachedConnectionManager":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        try:
            if self.connection.in_transaction:
                self.connection.rollback()
        finally:
            self.connection.close()

    @contextmanager
    def read_cursor(self) -> Generator[sqlite3.Cursor, None, None]:
        """
        Read cursor. Does not manage transactions.
        """
        cursor = self.connection.cursor()

        try:
            yield cursor
        finally:
            cursor.close()

    @contextmanager
    def write_cursor(self) -> Generator[sqlite3.Cursor, None, None]:
        """
        Write cursor with an explicit transaction.

        Commits on success and rolls back on failure.
        """
        cursor = self.connection.cursor()

        try:
            cursor.execute("BEGIN IMMEDIATE")

            yield cursor

            self.connection.commit()

        except Exception:
            self.connection.rollback()
            raise

        finally:
            cursor.close()

    @contextmanager
    def attached_read_cursor(self, alias: str, incoming_db_path: Path) -> Generator[sqlite3.Cursor, None, None]:
        """
        A read cursor that attaches an incoming database for the duration of the context.
        This allows for reading from the incoming database without permanently attaching it to the main connection.

        Parameters:
            alias: The alias to use for the attached database.
            incoming_db_path: The path to the incoming database file.
        """
        quoted_alias = quote_identifier(alias)

        with self.read_cursor() as read_cursor:
            attached = False

            try:
                read_cursor.execute(
                    f"ATTACH DATABASE ? AS {quoted_alias}",
                    (str(incoming_db_path),)
                )
                attached = True

                yield read_cursor

            finally:
                if self.connection.in_transaction:
                    self.connection.rollback()

                if attached:
                    read_cursor.execute(
                        f"DETACH DATABASE {quoted_alias}"
                    )

    def import_incoming_db(self, alias: str, incoming_db_path: Path) -> None:
        """
        Import supported tables from an incoming database into the local database.

        Parameters:
            alias: The alias to use for the attached database.
            incoming_db_path: The path to the incoming database file.
        """

        quoted_alias = quote_identifier(alias)

        with self.attached_read_cursor(alias, incoming_db_path) as read_cursor:

            # Retrieve incoming table names and schemas.
            query: sql = f"""
                SELECT name, sql
                FROM {quoted_alias}.sqlite_schema
                WHERE type = 'table'
                  AND name NOT LIKE 'sqlite_%'
                  AND sql IS NOT NULL
                ORDER BY name
            """
            tables: list[tuple[str, str]] = read_cursor.execute(query).fetchall()

            # Import data atomically.
            with self.write_cursor() as write_cursor:

                for table_name, create_sql in tables:
                    quoted_table = quote_identifier(table_name)

                    # Import nodes table into the main database, ignoring duplicates.
                    if table_name == "nodes":

                        query: sql = f"""
                            INSERT OR IGNORE INTO main.nodes
                            SELECT *
                            FROM {quoted_alias}.{quoted_table}
                        """
                        write_cursor.execute(query)

                    elif table_name == "artifact_usage_events":

                        query: sql = f"""
                            INSERT OR IGNORE INTO main.artifact_usage_events
                            SELECT *
                            FROM {quoted_alias}.{quoted_table}
                        """
                        write_cursor.execute(query)

            # write_cursor has committed before DETACH.


def quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'
