from pathlib import Path
import json
from typing import Any
import shutil

from anacostia.producers.base import Producer
from anacostia.utils.hashing import hash_file
from anacostia.utils.types import Artifact, JsonDict
from anacostia.utils.logging import log



class FileSystemProducer(Producer):
    """
    A specialized Producer that handles artifacts stored in the local filesystem.
    It moves files to a specified commit directory and registers them in the database.
    """

    def __init__(self, name: str, commit_directory: Path, logger=None):
        """
        Initialize a FileSystemProducer instance.

        Args:
            name (str): The name of the producer.
            commit_directory (Path): The directory where artifacts will be stored locally.
            logger (Logger, optional): A logger instance for logging messages. Defaults to None.
        """
        super().__init__(name=name, logger=logger)

        self.directory = commit_directory
        if not self.directory.exists():
            log(f"Directory {self.directory} does not exist. Creating it.", level="info", logger=self.logger)
            self.directory.mkdir(parents=True, exist_ok=True)

    def get_commit_directory(self) -> Path:
        """Get the commit directory where artifacts are stored."""
        return self.directory
    
    def register_artifact(self, file_path: Path, commit_path: Path, metadata: JsonDict = None, content: Any = None):
        """
        Moves the file from its current location to the producer's commit directory and registers it in the database.

        Args:
            file_path (Path): The current location of the file to be registered.
            commit_path (Path): The target location in the producer's commit directory where the file will be moved. Note that this path must be within the producer's commit directory.
            metadata (JsonDict, optional): Optional metadata associated with the artifact. Defaults to None.
            content (Any, optional): Optional content associated with the artifact. Defaults to None.
        """

        commit_path.parent.mkdir(parents=True, exist_ok=True)  # Ensure the parent directory exists
        shutil.move(file_path, commit_path)  # Move the file to the producer's directory

        # register the artifact into the database using the base class method
        artifact_hash = hash_file(commit_path)
        artifact_location = json.dumps({"path": str(commit_path)})
        artifact = Artifact(hash=artifact_hash, location=artifact_location)
        super().register_artifact(artifact, metadata, content)

        return artifact  # Return the registered artifact for further use if needed