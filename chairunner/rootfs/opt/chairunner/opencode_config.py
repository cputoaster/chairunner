#!/usr/bin/env python3
"""Helper to generate OpenCode configuration for local OpenAI-compatible LLMs."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any


def build_opencode_config(
    base_url: str,
    model_id: str,
    api_key: str = "",
) -> dict[str, Any]:
    """Build an opencode.json dict for a local OpenAI-compatible endpoint."""
    clean_url = base_url.strip().rstrip("/")
    clean_model = model_id.strip()
    key = api_key.strip() or "local"

    return {
        "$schema": "https://opencode.ai/config.json",
        "provider": {
            "local_llm": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Local LLM",
                "options": {
                    "baseURL": clean_url,
                    "apiKey": key,
                },
                "models": {
                    clean_model: {
                        "name": clean_model,
                    }
                },
            }
        },
        "model": f"local_llm/{clean_model}",
    }


def write_opencode_config(
    target_path: str | Path,
    base_url: str,
    model_id: str,
    api_key: str = "",
) -> Path:
    cfg = build_opencode_config(base_url, model_id, api_key)
    path = Path(target_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    return path


if __name__ == "__main__":
    if len(sys.argv) < 4:
        print(
            "Usage: opencode_config.py <target_path> <base_url> <model_id> [api_key]",
            file=sys.stderr,
        )
        raise SystemExit(1)
    write_opencode_config(
        sys.argv[1],
        sys.argv[2],
        sys.argv[3],
        sys.argv[4] if len(sys.argv) > 4 else "",
    )
