"""Logging setup for the CLI (library code only calls logging.getLogger)."""
import logging
import sys

LOG_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def setup_logging(level=logging.INFO, log_file=None):
    """Console logging; with log_file also every line into that file (UTF-8, common/run_log.py)."""
    # Logs contain characters like '—' / '→' / '×' that the Windows console codepage cannot print
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    handlers = [logging.StreamHandler()]
    if log_file is not None:
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(level=level, format=LOG_FORMAT, handlers=handlers, force=True)
