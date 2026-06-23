"""
config_loader.py — Configuration loader for the File Change Streaming Pipeline.

Loads config/config.yaml and applies environment variable overrides of the
form FCSP_<SECTION>_<KEY> (case-insensitive lookup).

Examples:
    export FCSP_KAFKA_BOOTSTRAP_SERVERS=broker1:9092,broker2:9092
    export FCSP_DATABASE_PROD_PASSWORD=supersecret
"""

import os
from pathlib import Path
from typing import Any, Dict

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"
ENV_PREFIX = "FCSP_"


def _apply_env_overrides(config: Dict[str, Any], key_path: list) -> Dict[str, Any]:
    """Recursively walk the config dict and replace values where a matching
    environment variable exists."""
    for key, value in config.items():
        current_path = key_path + [key]
        if isinstance(value, dict):
            _apply_env_overrides(value, current_path)
        else:
            env_var = ENV_PREFIX + "_".join(segment.upper() for segment in current_path)
            if env_var in os.environ:
                config[key] = _coerce_type(os.environ[env_var], value)
    return config


def _coerce_type(raw_value: str, original: Any) -> Any:
    """Cast an environment variable string to match the type of the original YAML value."""
    if isinstance(original, bool):
        return raw_value.lower() in ("1", "true", "yes", "on")
    if isinstance(original, int):
        try:
            return int(raw_value)
        except ValueError:
            return raw_value
    if isinstance(original, float):
        try:
            return float(raw_value)
        except ValueError:
            return raw_value
    return raw_value


def load_config(path: str = None) -> Dict[str, Any]:
    """Load and return the pipeline configuration, with environment variable overrides applied."""
    config_path = Path(path) if path else DEFAULT_CONFIG_PATH
    with open(config_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)
    return _apply_env_overrides(config, [])


if __name__ == "__main__":
    import json

    cfg = load_config()
    print(json.dumps(cfg, indent=2))
