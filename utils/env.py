"""Reads every setting from the .env file in the project root."""
import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def get_env(name, default=None, required=False):
    value = os.getenv(name)
    if value is None or value.strip() == "":
        if required:
            raise EnvironmentError(f"Missing required setting '{name}' in .env")
        return default
    return value.strip()


def get_int(name, default):
    return int(get_env(name, default))


def get_path(name, default):
    """Folder setting; relative paths are resolved against the project root."""
    path = Path(get_env(name, default))
    return path if path.is_absolute() else PROJECT_ROOT / path
