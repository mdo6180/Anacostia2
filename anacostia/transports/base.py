import os
from logging import Logger
import shutil
from pathlib import Path
from uuid import uuid4
from dataclasses import asdict
import json
from contextlib import contextmanager
from math import ceil

from anacostia.utils.logging import log
from anacostia.utils.connection import ConnectionManager
from anacostia.utils.types import Artifact
from anacostia.utils.hashing import hash_file
from anacostia.utils.package import create_deterministic_tar, gzip_file, TransferArtifact, TransferManifest, TransferManifestSignature
from anacostia.utils.merkle_tree import ProofEntry, generate_proof, merkle_root
from anacostia.utils.chunk import ChunkInfo, ChunkManifest, partition_file

sql = str   # alias of the str type for syntax highlighting using the Python Inline Source Syntax Highlighting extension by Sam Willis in VSCode.



class BaseTransport:
    def __init__(
        self, name: str, 
        transfers_directory: Path, 
        destination_pipeline_name: str,
        hash_chunk_size: int = -1, 
        logger: Logger = None
    ):
        """
        name: name of the Transport
        transfers_directory: directory where all of the Transport's packages will be stored.
        hash_chunk_size: size of the chunks to read when hashing files.
            - -1: no chunking, hash the entire file at once (default)
            - 1_048_576: 1 MB
            - 10_485_760: 10 MB
            - 104_857_600: 100 MB
        logger: logger for logging statements
        """

        self.name = name
        self.destination_pipeline_name = destination_pipeline_name
        self.hash_chunk_size = hash_chunk_size
        self.logger = logger
        self.run_id = 0

        # local tables
        self.transfer_artifacts_table = f"{self.name}_local_transfer_artifacts"
        self.transfers_table = f"{self.name}_local_transfers"
        self.chunks_table = f"{self.name}_local_chunks"

        self.transfer_artifacts: list[TransferArtifact] = []  # list of TransferArtifact objects to be added to the transfer package

        # global tables
        self.global_usage_table_name = "artifact_usage_events"

        self.transfers_directory = transfers_directory
        if not self.transfers_directory.exists():
            os.makedirs(self.transfers_directory)

    def set_pipeline_name(self, pipeline_name: str):
        self.pipeline_name = pipeline_name

    def set_db_folder(self, db_folder: str):
        self.db_folder = db_folder
        self.db_path = self.db_folder / "anacostia.db"
        
    def set_node_name(self, node_name: str):
        self.node_name = node_name
        
    def set_run_id(self, run_id: int):
        self.run_id = run_id

    def initialize_db_connection(self, filename: str):
        self.conn_manager = ConnectionManager(db_path=filename, logger=self.logger)
    
    def setup(self):
        """
        Create the local tables for this transport to track transfers, artifacts, and chunks.
        User implemented method (call super().setup() if overriding).
        To add additional tables, user can execute CREATE TABLE statements in their overridden setup() method.
        Make sure table names are unique to avoid conflicts with other transports and producers. 
        We recommend using the convention of prefixing table names with the transport or producer name, 
        e.g. f"{transport_name}_artifacts" for a transport's local table to track artifacts.

        sample implementation:

        ```
        def setup(self):
            super().setup()  # call the base class setup to create the local tables for this transport

            with self.conn_manager.write_cursor() as cursor:
                query: sql = f'''
                CREATE TABLE IF NOT EXISTS {self.name}_metadata (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    key TEXT NOT NULL,
                    value TEXT NOT NULL,
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
                );
                '''
                cursor.execute(query)
        ```
        """

        with self.conn_manager.write_cursor() as cursor:
            query: sql = f"""
            CREATE TABLE IF NOT EXISTS {self.transfers_table} (
                manifest_hash TEXT PRIMARY KEY,
                manifest_signature TEXT NOT NULL,
                manifest TEXT NOT NULL,
                transfer_id TEXT GENERATED ALWAYS AS (
                    json_extract(manifest, '$.transfer_id')
                ) STORED UNIQUE,
                archive_size INTEGER GENERATED ALWAYS AS (
                    json_extract(manifest, '$.archive_size')
                ) STORED,
                chunk_count INTEGER GENERATED ALWAYS AS (
                    json_extract(manifest, '$.chunk_count')
                ) STORED,
                source_pipeline_name TEXT GENERATED ALWAYS AS (
                    json_extract(manifest, '$.source_pipeline_name')    
                ) STORED,
                destination_pipeline_name TEXT GENERATED ALWAYS AS (
                    json_extract(manifest, '$.destination_pipeline_name')    
                ) STORED,
                previous_transfer_id TEXT GENERATED ALWAYS AS (
                    json_extract(manifest, '$.previous_transfer_id')
                ) STORED,
                previous_manifest_hash TEXT GENERATED ALWAYS AS (
                    json_extract(manifest, '$.previous_manifest_hash')
                ) STORED,
                transport_name TEXT NOT NULL,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
            );
            """
            cursor.execute(query)

            query: sql = f"""
            CREATE TABLE IF NOT EXISTS {self.transfer_artifacts_table} (
                artifact_hash TEXT NOT NULL,
                manifest_hash TEXT NOT NULL,
                filepath TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                source_pipeline_name TEXT NOT NULL,
                destination_pipeline_name TEXT NOT NULL,
                destination_stream TEXT NOT NULL,
                PRIMARY KEY (artifact_hash, manifest_hash),
                FOREIGN KEY (manifest_hash) REFERENCES {self.transfers_table}(manifest_hash) ON DELETE CASCADE
            );
            """
            cursor.execute(query)

            # Trigger to automatically insert transfer artifacts when a new transfer is added
            # Consider removing this trigger and manually inserting into transfer_artifacts_table
            query: sql = f"""
            CREATE TRIGGER IF NOT EXISTS insert_transfer_artifacts
            AFTER INSERT ON {self.transfers_table}
            BEGIN
                INSERT INTO {self.transfer_artifacts_table} (
                    artifact_hash,
                    filepath,
                    size_bytes,
                    source_pipeline_name,
                    destination_pipeline_name,
                    destination_stream,
                    manifest_hash
                )
                SELECT
                    json_extract(artifact.value, '$.artifact_hash'),
                    json_extract(artifact.value, '$.filepath'),
                    json_extract(artifact.value, '$.size_bytes'),
                    NEW.source_pipeline_name,
                    NEW.destination_pipeline_name,
                    json_extract(artifact.value, '$.destination_stream'),
                    NEW.manifest_hash
                FROM json_each(NEW.manifest, '$.transfer_artifacts') AS artifact;
            END;
            """
            cursor.execute(query)

            query: sql = f"""
            CREATE TABLE IF NOT EXISTS {self.chunks_table} (
                chunk_hash TEXT GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.chunk_hash')
                ) STORED,
                chunk_index INTEGER NOT NULL,
                chunk_json TEXT NOT NULL,
                manifest_hash TEXT NOT NULL,
                filename TEXT GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.filename')
                ) STORED,
                offset_bytes INTEGER GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.offset_bytes')
                ) STORED,
                size_bytes INTEGER GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.size_bytes')
                ) STORED,
                merkle_root TEXT GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.merkle_root')
                ) STORED,
                merkle_leaf_index INTEGER GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.merkle_leaf_index')
                ) STORED,
                merkle_proof TEXT GENERATED ALWAYS AS (
                    json_extract(chunk_json, '$.merkle_proof')
                ) STORED,
                PRIMARY KEY (chunk_index, manifest_hash),   /* chunk index is part of the primary key because two chunks can have the same hash (same content) but different indices */
                FOREIGN KEY (manifest_hash) REFERENCES {self.transfers_table}(manifest_hash) ON DELETE CASCADE
            );
            """
            cursor.execute(query)

    def restart_transport(self):
        self.clear_staging_directory()

    def clear_staging_directory(self):
        # clear any temp files in the staging directory from previous runs, so that we don't have any leftover temp files when we start a new run
        for filename in os.listdir(self.transfers_directory):
            path = os.path.join(self.transfers_directory, filename)
            if os.path.isfile(path):
                self.logger.warning(f"Transport {self.name} found leftover file {path} in staging directory from previous run. Removing it.")
                os.remove(path)
            elif os.path.isdir(path):
                self.logger.warning(f"Transport {self.name} found leftover directory {path} in staging directory from previous run. Removing it.")
                shutil.rmtree(path)
    
    def record_transfer(self, manifest_hash: str, manifest_signature: str, manifest: str):
        """
        Record a transfer in the local transfer table and the global usage table.
        """
        with self.conn_manager.write_cursor() as cursor:
            query: sql = f"""
            INSERT INTO {self.transfers_table} (manifest_hash, manifest_signature, manifest, transport_name)
            VALUES (?, ?, ?, ?);
            """
            cursor.execute(query, (manifest_hash, manifest_signature, manifest, self.name))

            query: sql = f"""
            INSERT INTO {self.global_usage_table_name} (artifact_hash, node_name, pipeline_name, run_id, state, details)
            VALUES (?, ?, ?, ?, ?, ?);
            """
            cursor.execute(query, (manifest_hash, self.name, self.pipeline_name, self.run_id, "created", manifest))

    def record_chunk(self, chunk: ChunkManifest):
        """
        Record a chunk in the local chunks table.

        transfer_manifest_hash: hash of the transfer manifest that this chunk belongs to
        chunk: ChunkManifest object to record
        """

        with self.conn_manager.write_cursor() as cursor:
            query: sql = f"""
            INSERT INTO {self.global_usage_table_name} (artifact_hash, node_name, pipeline_name, run_id, state, details)
            VALUES (?, ?, ?, ?, ?, ?);
            """
            cursor.execute(
                query, (chunk.chunk_info.sha256, self.name, self.pipeline_name, self.run_id, "created", json.dumps({**asdict(chunk)}))
            )

    @contextmanager
    def create_transfer_package(self, compression_level: int = 6, buffer_size: int = 1024 * 1024, partition_size: int = 1_048_576):
        """
        Context manager to create a package for the given artifact.
        Yields the path to the /data folder where all the files for the transfer package should be placed.
        Copy the artifact file into this folder, and when the context is exited, the package will be finalized (e.g., zipped, hashed, and partitioned).
        
        **Tip:** if you find that hashing is taking too long, you can either increase the hash_chunk_size in the constructor of the transport, 
        increase the compression_level (which will increase the time it takes to compress the package but it decreases the hashing time by reducing the size of the package), 
        or decrease the partition_size (the partitions will be hashed in parallel).

        Args:
            compression_level (int): The level of compression to use when creating the .tar.gz file,
                - 0: no compression
                - 1: fastest compression, least compression
                - 9: slowest compression, most compression
                - Default is 6 (balanced)
            buffer_size (int): The size of the buffer to use when reading and writing files during compression. The buffer size is in bytes. The following are some common sizes:
                - 1024: 1 KB
                - 1_048_576: 1 MB
                - 1_073_741_824: 1 GB
                - Default is 1 MB (1_048_576 bytes)
            partition_size (int): The size of the partitions to create when partitioning the .tar file. The partition size is in bytes. The following are some common sizes:
                - 1024: 1 KB
                - 1_048_576: 1 MB
                - 1_073_741_824: 1 GB
                - Default is 1 MB (1_048_576 bytes)
        """

        # Logic to create a folder for the transfer package inside the destination directory,
        # create the /data folder, and yield the path to it.
        transfer_id = f"transfer_{uuid4().hex}"
        package_path = self.transfers_directory / transfer_id
        log(message=f"Creating transfer package at '{package_path}'", level="info", logger=self.logger)

        # /data folder will contain the user_data folder and the anacostia.db file (and any other files that the transport may need to add to the package)
        self.data_folder_path = package_path / "data"
        self.data_folder_path.mkdir(parents=True, exist_ok=True)

        self.user_data_folder_path = self.data_folder_path / "user_data"  # create a /data folder inside the transfer package for the user to add files to
        self.user_data_folder_path.mkdir(parents=True, exist_ok=True)

        # Yield the path to the /data folder to the user
        yield self.user_data_folder_path    

        # create transfer package once user is done adding files to the package
        try:
            # Creating tar file from the /data folder
            # transfer_7bs43.../data/user_data -> transfer_7bs43.../data/user_data.tar
            user_tar_path = self.data_folder_path / "user_data.tar"
            user_tar_path = create_deterministic_tar(self.user_data_folder_path, user_tar_path)

            shutil.rmtree(self.user_data_folder_path)  # Remove the /data/user_data folder after creating the .tar file

            # Compress tar archive using gzip
            # transfer_7bs43.../data/user_data.tar -> transfer_7bs43.../data/user_data.tar.gz
            gzip_path = self.data_folder_path / "user_data.tar.gz"
            gzip_path = gzip_file(user_tar_path, gzip_path, compression_level=compression_level, buffer_size=buffer_size)

            # hash the compressed archive and get its size
            gzip_sha256 = hash_file(gzip_path)
            gzip_size = gzip_path.stat().st_size

            os.remove(user_tar_path)  # Remove the /data/user_data.tar file after creating the /data/user_data.tar.gz file

            # create the transfer manifest
            transfer_manifest = TransferManifest(
                transfer_id=transfer_id,
                transfer_artifacts=self.transfer_artifacts,
                archive_size=gzip_size,
                archive_sha256=gzip_sha256,
                source_pipeline_name=self.pipeline_name,
                destination_pipeline_name=self.destination_pipeline_name,
                previous_transfer_id=None,      # can be set if needed
                previous_transfer_sha256=None   # can be set if needed
            )

            # create the transfer_manifest.json file
            transfer_manifest_path = package_path / "transfer_manifest.json"
            with transfer_manifest_path.open("x", encoding="utf-8") as manifest_file:
                json.dump(
                    {
                        **asdict(transfer_manifest),
                        "transfer_artifacts": [asdict(artifact) for artifact in self.transfer_artifacts],
                    },
                    manifest_file,
                    indent=4,
                )
                manifest_file.write("\n")

            transfer_manifest_signature = TransferManifestSignature(
                transfer_id=transfer_id,
                manifest_signature=f"some_signature_{uuid4().hex}",
                manifest_hash=hash_file(transfer_manifest_path)
            )
            transfer_manifest_signature_path = package_path / "signature.json"
            with transfer_manifest_signature_path.open("x", encoding="utf-8") as signature_file:
                json.dump(
                    {**asdict(transfer_manifest_signature)},
                    signature_file,
                    indent=4
                )
                signature_file.write("\n")

            self.record_transfer(
                manifest_hash=transfer_manifest_signature.manifest_hash,
                manifest_signature=transfer_manifest_signature.manifest_signature,  # Placeholder for actual signature
                manifest=json.dumps(asdict(transfer_manifest))
            )

            # Copy database file to the /data directory
            self.conn_manager.copy_database(self.data_folder_path / "anacostia.db")

            data_tar_path = package_path / "data.tar"
            data_tar_path = create_deterministic_tar(self.data_folder_path, data_tar_path)

            shutil.rmtree(self.data_folder_path)  # Remove the /data folder after creating the .tar file

            data_gzip_path = package_path / "data.tar.gz"
            data_gzip_path = gzip_file(data_tar_path, data_gzip_path, compression_level=compression_level, buffer_size=buffer_size)

            os.remove(data_tar_path)  # Remove the /data/data.tar file after creating the /data/data.tar.gz file

            # determine the number of chunks to create based on the partition size
            # Note: num_chunks = 1 means no partitioning, just one chunk
            db_size = self.db_path.stat().st_size
            approximate_total_size = gzip_size + db_size + 1024  # add 1KB for the transfer manifest and signature files
            num_chunks = ceil(approximate_total_size / partition_size)

            if num_chunks == 1:
                # Creating the final tar file before sending to receiver pipeline
                final_tar_path = self.transfers_directory / f"{transfer_id}.tar"
                create_deterministic_tar(package_path, final_tar_path)

            elif num_chunks > 1:
                # partition the .tar.gz file into chunks and hash each chunk
                chunks_directory = package_path / "chunks"
                chunks_directory.mkdir(parents=True, exist_ok=True)

                chunks: list[ChunkInfo] = partition_file(
                    source_path=data_gzip_path,
                    chunks_directory=chunks_directory,
                    chunk_size=partition_size,
                    buffer_size=buffer_size
                )

                # generate merkle root and proofs for each chunk
                hashes = [bytes.fromhex(chunk.sha256) for chunk in chunks]
                root = merkle_root(hashes).hex()
                for chunk in chunks:
                    chunk_folder = chunks_directory / f"{transfer_id}-{chunk.filename.strip('.bin')}"
                    chunk_folder.mkdir(parents=True, exist_ok=True)
                    chunk_file_path = chunk_folder / chunk.filename

                    # Move the chunk file to the chunk folder and copy the transfer manifest and signature files to the chunk folder
                    shutil.move(str(chunks_directory / chunk.filename), str(chunk_file_path))
                    shutil.copy2(str(transfer_manifest_path), str(chunk_folder / "transfer_manifest.json"))
                    shutil.copy2(str(transfer_manifest_signature_path), str(chunk_folder / "signature.json"))

                    # create the chunk manifest file for each chunk folder
                    chunk_manifest_path = chunk_folder / "chunk.json"
                    with chunk_manifest_path.open("x", encoding="utf-8") as manifest_file:
                        proof = generate_proof(hashes, leaf_index=chunk.index)
                        proof = [ProofEntry(side=entry.side, hash=entry.hash.hex()) for entry in proof]

                        chunk_manifest = ChunkManifest(
                            transfer_id=transfer_id,
                            chunk_count=num_chunks,
                            chunk_info=chunk,
                            merkle_root=root,
                            merkle_leaf_index=chunk.index,      # Note: leaf index is the index of the chunk in the list of chunks
                            merkle_proof=proof,
                        )

                        json.dump(
                            {
                                **asdict(chunk_manifest),
                                "chunk_info": asdict(chunk),
                                "merkle_proof": [asdict(entry) for entry in proof],
                            },
                            manifest_file,
                            indent=2,
                        )
                        manifest_file.write("\n")

                        # record the chunk in the local chunks table and the global usage table
                        self.record_chunk(chunk=chunk_manifest)

                    chunk_tar = chunks_directory / f"{chunk_folder.name}.tar"
                    create_deterministic_tar(chunk_folder, chunk_tar)

                    # shutil.rmtree(chunk_folder)  # Remove the chunk folder after creating the .tar file

            self.transfer_artifacts = []

        except Exception as e:
            log(message=f"Error occurred while creating transfer package: {e}", level="error", logger=self.logger)
            raise e

        finally:
            # Clean up if necessary
            pass
    
    def add_to_package(self, artifact_hash: str, src_path: Path, dest_path: Path, dest_stream: str) -> Artifact:
        """
        Add an artifact to the transfer package by moving it from the staging directory to the final directory,
        hashing it, and registering it in the local and global databases.

        Args:
            artifact_hash (str): The hash of the artifact to be added to the package.
            src_path (Path): The path to the artifact in the staging directory.
            dest_path (Path): The path to move the artifact to in the package's /data directory. 
            dest_stream (str): The name of the destination stream.
            Note: The final path must be within the directory specified in the directory argument in the class constructor.
            Note: The final path must be within the directory specified in the directory argument in the class constructor.

        Returns:
            Artifact: The committed artifact object where Artifact(location={"path": str(dest_path)}, hash=artifact_hash).
        """

        if not isinstance(src_path, Path):
            raise TypeError("src_path must be of type pathlib.Path")

        if not isinstance(dest_path, Path): 
            raise TypeError("dest_path must be of type pathlib.Path")
        
        if not dest_path.is_relative_to(self.transfers_directory):
            raise ValueError(f"Destination path {dest_path} is not within the directory {self.transfers_directory}")

        # move the artifact
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(src_path), str(dest_path))

        filepath = dest_path.relative_to(self.user_data_folder_path).as_posix()  # Store the relative path to the transfers directory

        self.transfer_artifacts.append(TransferArtifact(
            artifact_hash=artifact_hash,
            filepath=filepath,
            size_bytes=dest_path.stat().st_size,
            destination_stream=dest_stream
        ))
