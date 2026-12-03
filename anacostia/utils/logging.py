import logging
import traceback
from pathlib import Path

# Note: The PACKAGE_ROOT is set to the anacostia folder.
# Path(__file__).resolve() gives the absolute path of the current file (logging.py).
# Path(__file__).resolve().parent gives the parent directory of the current file (utils).
# Path(__file__).resolve().parent.parent gives the parent directory of utils, which is the anacostia folder
PACKAGE_ROOT = Path(__file__).resolve().parent.parent



def log(message: str, level: str, logger: logging.Logger = None):
    """
    Log a message at the specified level. If logger is None, print the message to stdout. Otherwise, use the provided logger to log the message.

    level:
      - "debug"
      - "info"
      - "warning"
      - "error"
      - "critical"
    """

    if logger is None:
        print(f"{level.upper()}: {message}")
    else:
        if level == "debug":
            logger.debug(message)
        elif level == "info":
            logger.info(message)
        elif level == "warning":
            logger.warning(message)
        elif level == "error":
            logger.error(message)
        elif level == "critical":
            logger.critical(message)
        else:
            raise ValueError(f"Unknown log level: {level}")


def log_exception(exception: Exception, message: str, logger: logging.Logger = None):
    """
    Log an error message. If logger is None, print the message to stdout. Otherwise, use the provided logger to log the message.
    """

    frames = traceback.extract_tb(exception.__traceback__)

    frame = next(
        (
            frame for frame in reversed(frames)
            if Path(frame.filename).resolve().is_relative_to(PACKAGE_ROOT)
        ),
        frames[-1]
    )

    log_statement = f"""
    Message: {message}
    File: {frame.filename}
    Line {frame.lineno}
    Code: {frame.line}
    Exception: {exception}
    """
    log(log_statement, level="error", logger=logger)