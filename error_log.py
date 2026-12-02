"""Local rotating error log. Never serialize request bodies, headers or signed URLs."""
import logging
from logging.handlers import RotatingFileHandler
import re
import traceback
from pathlib import Path

DIRECTORY = Path.home() / "Library" / "Logs" / "SwiftTrade"
logger = logging.getLogger("swifttrade.errors")
logger.propagate = False
logger.setLevel(logging.INFO)


def initialize():
    DIRECTORY.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not logger.handlers:
        handler = RotatingFileHandler(DIRECTORY / "errors.log", maxBytes=2_000_000,
                                      backupCount=3, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(threadName)s %(message)s"))
        logger.addHandler(handler)


def record(source, exc):
    if not logger.handlers:
        return
    message = str(exc)
    message = re.sub(r"(?:https?|wss?)://[^\s]+", "[URL]", message, flags=re.I)
    message = re.sub(r"(?i)(authorization|signature|listenKey|api[-_]?key|secret|token)\W+[^\s,}]+",
                     r"\1=[redacted]", message)
    message = re.sub(r"[A-Za-z0-9_+/=-]{32,}", "[redacted]", message)
    frames = traceback.extract_tb(exc.__traceback__)
    location = " > ".join(f"{Path(f.filename).name}:{f.lineno} {f.name}" for f in frames)
    logger.error("%s | %s | %s | %s", source, type(exc).__name__, " ".join(message.split())[:1200], location)
