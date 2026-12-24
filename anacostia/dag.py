from dataclasses import asdict
import json
import shutil
import threading
import time
from typing import List
from logging import Logger
from pathlib import Path
import tarfile
import os
import tarfile

from anacostia.streams.base import Stream
from anacostia.streams.filesystem import DirectoryStream
from anacostia.node import Stage
from anacostia.utils.connection import ConnectionManager, AttachedConnectionManager
from anacostia.utils.logging import log
from anacostia.utils.hashing import hash_file_object
from anacostia.utils.extraction import inspect_tar_gz, extract_tar_gz
from anacostia.utils.merkle_tree import ProofEntry, verify_proof
from anacostia.utils.logging import log_exception
from anacostia.utils.chunk import ChunkManifest, combine_binary_files

sql = str   # alias of the str type for syntax highlighting using the Python Inline Source Syntax Highlighting extension by Sam Willis in VSCode.



class Graph:
    def __init__(self, name: str, nodes: List[Stage], db_folder: Path = ".anacostia", logger: Logger = None) -> None:
        self.name = name
        self.nodes = nodes
        self.db_folder = db_folder
        self.logger = logger
        self._stop = threading.Event()

        self.global_usage_table_name = "artifact_usage_events"
        self.provenance_graph_table_name = "provenance_graph"

        if not self.db_folder.exists():
            self.db_folder.mkdir(parents=True, exist_ok=True)
        
        self.db_path = self.db_folder / 'anacostia.db'
        if self.db_path.exists() is True:
            log(f"Database found at {self.db_path}. Connecting...", level="info", logger=self.logger)

        self.receiving_directory = self.db_folder / 'receiving'
        if not self.receiving_directory.exists():
            self.receiving_directory.mkdir(parents=True, exist_ok=True)
            log(f"Created receiving directory at {self.receiving_directory}.", level="info", logger=self.logger)

        self.chunks_directory = self.db_folder / 'chunks'
        self.chunks_receiving_directory = self.chunks_directory / 'receiving'
        if not self.chunks_receiving_directory.exists():
            self.chunks_receiving_directory.mkdir(parents=True, exist_ok=True)
            log(f"Created chunks directory and chunks receiving directory at {self.chunks_receiving_directory}.", level="info", logger=self.logger)

        self.staging_directory = self.db_folder / 'staging'
        if not self.staging_directory.exists():
            self.staging_directory.mkdir(parents=True, exist_ok=True)
            log(f"Created staging directory at {self.staging_directory}.", level="info", logger=self.logger)

        self.storage_directory = self.db_folder / 'storage'
        if not self.storage_directory.exists():
            self.storage_directory.mkdir(parents=True, exist_ok=True)
            log(f"Created storage directory at {self.storage_directory}.", level="info", logger=self.logger)

        self.junk_directory = self.db_folder / 'junk'
        if not self.junk_directory.exists():
            self.junk_directory.mkdir(parents=True, exist_ok=True)
            log(f"Created junk directory at {self.junk_directory}.", level="info", logger=self.logger)

        self.conn_manager = ConnectionManager(self.db_path, logger=self.logger)
        self.conn_manager.create_global_tables()
        self.conn_manager.insert_node(self.name, "pipeline", self.name)

        self.streams: List[Stream] = []

        for node in self.nodes:
            # initialize DB connection for each node, its consumers, and producers
            node.set_pipeline_name(self.name)  # Set the pipeline name for the node to the graph's name
            node.set_db_path(self.db_path)
            node.initialize_db_connection(self.db_path)
            self.conn_manager.insert_node(node.name, "stage", self.name)
            node.set_db_folder(self.db_folder)
            node.set_staging_directory(self.staging_directory)
            node.setup()

            for consumer in node.consumers:
                stream = consumer.stream

                consumer.set_pipeline_name(self.name)
                consumer.set_db_path(self.db_path)
                self.conn_manager.insert_node(
                    node_name=consumer.name, node_type="consumer", pipeline_name=self.name, 
                    predecessor_name=stream.name, predecessor_type="stream",
                    successor_name=node.name, successor_type="stage"
                )

                stream.set_pipeline_name(self.name)
                stream.initialize_db_connection(self.db_path)
                self.conn_manager.insert_node(
                    node_name=stream.name, node_type="stream", pipeline_name=self.name,
                    successor_name=consumer.name, successor_type="consumer"
                )
                stream.setup()
                self.streams.append(stream)
                
            for producer in node.producers:
                producer.set_pipeline_name(self.name)
                producer.set_db_folder(self.db_folder)
                producer.initialize_db_connection(self.db_path)
                self.conn_manager.insert_node(
                    node_name=producer.name, node_type="producer", pipeline_name=self.name,
                    predecessor_name=node.name, predecessor_type="stage"
                )
                producer.setup()

            for transport in node.transports:
                transport.set_pipeline_name(self.name)  # Set the pipeline name for the transport to the graph's name
                transport.set_db_folder(self.db_folder)
                transport.initialize_db_connection(self.db_path)
                self.conn_manager.insert_node(
                    node_name=transport.name, node_type="transport", pipeline_name=self.name,
                    predecessor_name=node.name, predecessor_type="stage"
                )
                transport.setup()

    def get_unpackaged_transfers(self):
        """
        Get all transfers from the global_usage table for this graph.
        """
        with self.conn_manager.read_cursor() as cursor:
            query: sql = f"""
            SELECT details FROM {self.global_usage_table_name}
            JOIN nodes ON {self.global_usage_table_name}.node_name = nodes.node_name 
            WHERE node_type = 'pipeline' and state = 'unpackaged';
            """
            cursor.execute(query)
            transfer_details = cursor.fetchall()

            transfer_ids = []
            for transfer in transfer_details:
                transfer = transfer[0]  # unpack the tuple
                details = json.loads(transfer)
                transfer_ids.append(details["transfer_id"])
                
            return transfer_ids

    def record_chunk_event(self, chunk_manifest: ChunkManifest, state: str):
        with self.conn_manager.write_cursor() as cursor:
            query: sql = f"""
                INSERT OR IGNORE INTO {self.global_usage_table_name} (artifact_hash, node_name, pipeline_name, run_id, state, details)
                VALUES (?, ?, ?, NULL, ?, ?);
            """
            cursor.execute(
                query, 
                (
                    chunk_manifest.chunk_info.sha256, self.name, self.name, state, 
                    json.dumps(chunk_manifest.to_dict())
                )
            )

    def monitor_receiving_directory(self):
        log(f"Monitoring receiving directory at {self.receiving_directory}.", level="info", logger=self.logger)
        while self._stop.is_set() is False:
            
            # Assumption: everything in the receiving directory is a tar file that has been transferred from a remote location. 
            # The tar file contains a transfer_manifest.json, a signature.json, and maybe a chunk.json
            for transfer_package in self.receiving_directory.iterdir():
                if transfer_package.is_file() and transfer_package.suffix == ".tar" and transfer_package.name.startswith("transfer_"):

                    # check in database if this transfer package has already been processed 
                    # Note: at this point in the process, the incoming database has not yet been imported into the main database.
                    transfer_id = transfer_package.stem
                    unpackaged_transfer_ids = self.get_unpackaged_transfers()
                    if transfer_id in unpackaged_transfer_ids:
                        log(f"Transfer package {transfer_package} has already been processed.", level="info", logger=self.logger)
                        continue

                    try:
                        with tarfile.open(transfer_package, "r") as tar:
                            contents = [Path(member.name) for member in tar.getmembers()]
                            transfer_folder = contents[0]   # first member of the tar file is the name of the transfer folder, which is also the transfer_id

                            # if a chunk.json file is found in the tar file, then we can assume this transfer package is a chunked transfer
                            # and we can move it to the chunks directory.
                            if transfer_folder / "chunk.json" in contents:
                                log(f"Transfer package {transfer_package} contains a chunk.json. Moving to chunks receiving directory.", level="info", logger=self.logger)
                                transfer_package.rename(self.chunks_receiving_directory / transfer_package.name)
                                continue

                            if transfer_folder / "transfer_manifest.json" not in contents:
                                log(f"Transfer package {transfer_package} does not contain a transfer_manifest.json. Skipping.", level="warning", logger=self.logger)
                                continue

                            if transfer_folder / "signature.json" not in contents:
                                log(f"Transfer package {transfer_package} does not contain a signature.json. Skipping.", level="warning", logger=self.logger)
                                continue

                            with (
                                tar.extractfile(str(transfer_folder / "transfer_manifest.json")) as manifest_file, 
                                tar.extractfile(str(transfer_folder / "signature.json")) as signature_file
                            ):
                                manifest = json.load(manifest_file)
                                manifest_signature = json.load(signature_file)

                                expected_sha256 = manifest_signature['manifest_hash']
                                if expected_sha256 is None:
                                    log(f"Transfer package {transfer_package} does not contain a SHA-256 hash in signature.json. Skipping.", level="warning", logger=self.logger)
                                    continue
                                
                                # Calculate the SHA-256 hash of the transfer_manifest.json
                                actual_sha256 = hash_file_object(manifest_file)
                                if actual_sha256 != expected_sha256:
                                    log(f"SHA-256 hash mismatch for transfer package {transfer_package}. Expected: {expected_sha256}, Actual: {actual_sha256}. Skipping.", level="error", logger=self.logger)
                                    continue

                                destination_pipeline_name = manifest["destination_pipeline_name"]
                                if destination_pipeline_name != self.name:
                                    log(f"Destination pipeline '{destination_pipeline_name}' does not match current graph name '{self.name}'. Skipping.", level="error", logger=self.logger)
                                    continue

                                # If the transfer package is valid, we can extract it to the staging directory and record its usage in the global_usage table.
                                self.conn_manager.insert_run_event(
                                    artifact_hash=actual_sha256,
                                    node_name=self.name,
                                    pipeline_name=self.name,
                                    state="received",
                                    details=manifest
                                )

                            log(f"Extracting transfer package {transfer_package} to staging directory.", level="info", logger=self.logger)
                            tar.extractall(path=self.staging_directory)
                            log(f"Extracted transfer package {transfer_package} to staging directory.", level="info", logger=self.logger)

                            self.conn_manager.insert_run_event(
                                artifact_hash=actual_sha256,
                                node_name=self.name,
                                pipeline_name=self.name,
                                state="unpackaged",
                                details=manifest
                            )

                    except Exception as e:
                        log_exception(exception=e, message=f"Failed to extract transfer package {transfer_package}", logger=self.logger)
                        continue

                    # After extracting, we can remove the original tar file
                    transfer_package.unlink()
                    log(f"Removed transfer package {transfer_package} after extraction.", level="info", logger=self.logger)
                
                else:
                    log(f"Skipping non-tar file {transfer_package} in receiving directory.", level="warning", logger=self.logger)

            time.sleep(0.2)  # Sleep for a short duration to avoid busy waiting

        log(f"Stopped monitoring receiving directory at {self.receiving_directory}.", level="info", logger=self.logger)

    def monitor_staging_directory(self):
        log(f"Monitoring staging directory at {self.staging_directory}.", level="info", logger=self.logger)
        while self._stop.is_set() is False:

            for transfer_folder in self.staging_directory.iterdir():
                if transfer_folder.is_dir() and transfer_folder.name.startswith("transfer_"):
                    data_compress_path = transfer_folder / "data.tar.gz"

                    # inspect data.tar.gz file using the information in transfer_manifest.json before extracting it to the transfer folder.
                    manifest_path = transfer_folder / "transfer_manifest.json"
                    with open(manifest_path, "r") as manifest_file:
                        manifest = json.load(manifest_file)

                        streams = [stream.name for stream in self.streams]
                        transfer_artifacts = manifest["transfer_artifacts"]

                        for artifact in transfer_artifacts:
                            destination_stream_name = artifact["destination_stream"]
                            if destination_stream_name not in streams:
                                log(f"Destination stream '{destination_stream_name}' for artifact '{artifact['artifact_id']}' not found in graph streams. Skipping.", level="error", logger=self.logger)
                                continue

                        # inspect the data.tar.gz file to ensure it meets the security policy and size limits before extracting it.
                        inspected_entries = inspect_tar_gz(data_compress_path)

                        # uncompress the data.tar.gz file into the transfer folder and remove the data.tar.gz file
                        temp_extract_dir = transfer_folder / "temp_extract"
                        extract_tar_gz(data_compress_path, temp_extract_dir)
                        os.remove(data_compress_path)
                        shutil.move(str(temp_extract_dir / "data"), str(transfer_folder / "data"))

                        # After extracting the data.tar.gz file, we can import the anacostia.db file into the main database using an attached connection.
                        data_folder = transfer_folder / "data"
                        incoming_db_path = transfer_folder / "data" / "anacostia.db"
                        alias = "incoming"

                        with AttachedConnectionManager(self.db_path, logger=self.logger) as attached_connection_manager:
                            attached_connection_manager.import_incoming_db(alias, incoming_db_path)

                        user_data_compress_path = data_folder / "user_data.tar.gz"
                        user_data_folder = transfer_folder / "user_data"
                        extract_tar_gz(user_data_compress_path, temp_extract_dir / "user_data")
                        os.remove(user_data_compress_path)
                        shutil.move(str(temp_extract_dir / "user_data" / "user_data"), str(user_data_folder))

                        shutil.rmtree(temp_extract_dir)

                        # extract_tar_gz unpacked the data.tar.gz file into a "data" folder inside the transfer folder. 
                        # The artifacts are now located in transfer_folder/data/data
                        for artifact_entry in transfer_artifacts:
                            artifact_location = user_data_folder / artifact_entry["filepath"]

                            for stream in self.streams:
                                if stream.name == artifact_entry["destination_stream"]:
                                    if not isinstance(stream, DirectoryStream):
                                        log(f"Stream '{stream.name}' is not a DirectoryStream. Cannot add artifact '{artifact_entry['artifact_id']}' to it.", level="error", logger=self.logger)
                                        continue
                                    else:
                                        stream_folder = stream.directory
                                        destination_path = stream_folder / artifact_entry["filepath"]
                                        destination_path.parent.mkdir(parents=True, exist_ok=True)
                                        artifact_location.rename(destination_path)
                                        log(f"Moved artifact '{artifact_entry['filepath']}' to stream '{stream.name}' from transfer folder '{transfer_folder}'.", level="info", logger=self.logger)
                                        break

                        # remove data folder after moving all artifacts to their respective streams
                        shutil.rmtree(data_folder)
                        shutil.rmtree(user_data_folder)

                        # move tranfer folder to storage directory after moving all artifacts to their respective streams
                        storage_transfer_folder = self.storage_directory / transfer_folder.name
                        transfer_folder.rename(storage_transfer_folder)

            time.sleep(0.2)  # Sleep for a short duration to avoid busy waiting

        log(f"Stopped monitoring staging directory at {self.staging_directory}.", level="info", logger=self.logger)

    def monitor_chunks_directory(self):
        log(f"Monitoring chunks directory at {self.chunks_receiving_directory}.", level="info", logger=self.logger)
        while self._stop.is_set() is False:
            for chunk_tar in self.chunks_receiving_directory.iterdir():
                if chunk_tar.is_file() and chunk_tar.suffix == ".tar":
                    try:
                        with tarfile.open(chunk_tar, "r") as tar:
                            contents = [Path(member.name) for member in tar.getmembers()]

                            chunk_folder = contents[0]   # first member of the tar file is the name of the chunk folder, which is also the transfer_id
                            with (
                                tar.extractfile(str(chunk_folder / "transfer_manifest.json")) as transfer_manifest_file,
                                tar.extractfile(str(chunk_folder / "signature.json")) as signature_file,
                                tar.extractfile(str(chunk_folder / "chunk.json")) as chunk_manifest_file
                            ):
                                transfer_manifest = json.load(transfer_manifest_file)
                                signature_json = json.load(signature_file)

                                chunk_manifest = json.load(chunk_manifest_file)
                                chunk_manifest = ChunkManifest.from_dict(chunk_manifest)

                                destination_pipeline_name = transfer_manifest["destination_pipeline_name"]
                                if destination_pipeline_name != self.name:
                                    log(f"Destination pipeline '{destination_pipeline_name}' does not match current graph name '{self.name}'. Skipping chunk package {chunk_tar}.", level="error", logger=self.logger)
                                    continue

                                actual_manifest_hash = hash_file_object(transfer_manifest_file)
                                expected_manifest_hash = signature_json['manifest_hash']
                                if actual_manifest_hash != expected_manifest_hash:
                                    log(f"SHA-256 hash mismatch for transfer_manifest.json in chunk package {chunk_tar}. Expected: {expected_manifest_hash}, Actual: {actual_manifest_hash}. Skipping.", level="error", logger=self.logger)
                                    continue

                                transfer_id = transfer_manifest["transfer_id"]

                                # create a temporary directory to extract the chunk tar file
                                temp_extract_dir = self.chunks_directory / transfer_id
                                if not temp_extract_dir.exists():
                                    temp_extract_dir.mkdir(parents=True, exist_ok=True)

                                temp_chunks_dir = temp_extract_dir / "chunks"
                                if not temp_chunks_dir.exists():
                                    temp_chunks_dir.mkdir(parents=True, exist_ok=True)

                                # Save transfer_manifest.json
                                with open(temp_extract_dir / "transfer_manifest.json", "w", encoding="utf-8") as f:
                                    json.dump(transfer_manifest, f, indent=4)

                                # Save signature.json
                                with open(temp_extract_dir / "signature.json", "w", encoding="utf-8") as f:
                                    json.dump(signature_json, f, indent=4)

                                # Transfer over chunk.json and chunk-*.bin files to the temp_chunks_dir
                                chunk_filename = Path(chunk_manifest.chunk_info.filename)
                                expected_chunk_hash = chunk_manifest.chunk_info.sha256
                                num_chunks_expected = chunk_manifest.chunk_count
                                merkle_root = chunk_manifest.merkle_root
                                merkle_proof = chunk_manifest.merkle_proof

                                # Extract the chunk binary file to the temp_chunks_dir
                                with tar.extractfile(str(chunk_folder / chunk_filename)) as chunk_file:
                                    chunk_hash = hash_file_object(chunk_file)

                                    if chunk_hash != expected_chunk_hash:
                                        log(f"SHA-256 hash mismatch for chunk {chunk_filename} in chunk package {chunk_tar}. Expected: {expected_chunk_hash}, Actual: {chunk_hash}. Skipping.", level="error", logger=self.logger)
                                        continue

                                    if not verify_proof(bytes.fromhex(chunk_hash), merkle_proof, bytes.fromhex(merkle_root)):
                                        log(f"Merkle proof verification failed for chunk {chunk_filename} in chunk package {chunk_tar}. Skipping.", level="error", logger=self.logger)
                                        continue

                                    with open(temp_chunks_dir / chunk_filename.name, "wb") as f:
                                        shutil.copyfileobj(chunk_file, f)

                                    self.record_chunk_event(
                                        chunk_manifest=chunk_manifest,
                                        state="received"
                                    )

                                temp_chunk_json_path = temp_chunks_dir / f"{chunk_filename.stem}.json"
                                with open(temp_chunk_json_path, "w", encoding="utf-8") as f:
                                    json.dump(chunk_manifest.to_dict(), f, indent=4)

                                current_chunk_count = sum(1 for f in temp_chunks_dir.glob("*.bin") if f.is_file())
                                if current_chunk_count == num_chunks_expected:
                                    log(f"All {num_chunks_expected} chunks for transfer {transfer_id} have been received. Combining chunks.", level="info", logger=self.logger)

                                    # Combine the binary chunk files into a single data.tar.gz file
                                    combined_file_path = temp_extract_dir / f"data.tar.gz"
                                    binary_chunk_files = sorted(temp_chunks_dir.glob("chunk-*.bin"), key=lambda x: x.name)
                                    combine_binary_files(binary_chunk_files, combined_file_path)

                                    shutil.rmtree(temp_chunks_dir)     # Remove the temporary chunks directory after processing

                                    # Move the processed transfer folder to the staging directory for further processing
                                    shutil.move(str(temp_extract_dir), str(self.staging_directory / transfer_id))

                        os.remove(chunk_tar)  # Remove the original chunk tar file after processing

                    except Exception as e:
                        log_exception(exception=e, message=f"Failed to process chunk package {chunk_tar}", logger=self.logger)
                        continue

            time.sleep(0.2)  # Sleep for a short duration to avoid busy waiting

        log(f"Stopped monitoring chunks directory at {self.chunks_receiving_directory}.", level="info", logger=self.logger)

    def start(self):
        log(f"Starting graph '{self.name}' with {len(self.nodes)} nodes.", level="info", logger=self.logger)
        for node in self.nodes:
            node.start()

        self.receiving_directory_monitor_thread = threading.Thread(
            name=f"{self.name}-receiving-monitor",
            target=self.monitor_receiving_directory, 
            daemon=True
        )
        self.receiving_directory_monitor_thread.start()

        self.staging_directory_monitor_thread = threading.Thread(
            name=f"{self.name}-staging-monitor",
            target=self.monitor_staging_directory,
            daemon=True
        )
        self.staging_directory_monitor_thread.start()

        self.chunks_directory_monitor_thread = threading.Thread(
            name=f"{self.name}-chunks-monitor",
            target=self.monitor_chunks_directory,
            daemon=True
        )
        self.chunks_directory_monitor_thread.start()

    def join(self):
        for node in self.nodes:
            node.join()

        self.receiving_directory_monitor_thread.join()
        self.staging_directory_monitor_thread.join()
        self.chunks_directory_monitor_thread.join()

    def stop(self):
        log(f"Stopping graph '{self.name}' with {len(self.nodes)} nodes.", level="info", logger=self.logger)
        self._stop.set()
        for node in self.nodes:
            node.stop_consumers()
