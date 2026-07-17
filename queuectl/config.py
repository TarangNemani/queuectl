"""Configuration management: max_retries and backoff_base, persisted to disk."""

import json
import os

from . import storage as storage_mod

DEFAULTS = {"max_retries": 3, "backoff_base": 2}


def _config_file() -> str:
    # Resolved at call-time (not import-time) so it always matches the
    # current QUEUECTL_HOME, even if storage was reloaded (e.g. in tests).
    return os.path.join(storage_mod.DATA_DIR, "config.json")


def load_config() -> dict:
    storage_mod.ensure_data_dir()
    config_file = _config_file()
    if not os.path.exists(config_file):
        save_config(DEFAULTS)
        return dict(DEFAULTS)
    with open(config_file) as f:
        cfg = json.load(f)
    merged = dict(DEFAULTS)
    merged.update(cfg)
    return merged


def save_config(cfg: dict) -> None:
    storage_mod.ensure_data_dir()
    with open(_config_file(), "w") as f:
        json.dump(cfg, f, indent=2)


def set_config(key: str, value) -> dict:
    cfg = load_config()
    cfg[key] = value
    save_config(cfg)
    return cfg
