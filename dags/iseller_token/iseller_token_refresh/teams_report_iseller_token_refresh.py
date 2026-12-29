"""
Teams (Power Automate) notification untuk token refresh harian iSeller (semua toko): hanya saat gagal.

Mirror fakta yang sama dengan email gagal di etl_orchestrator (tanpa isi token). Best-effort via post_teams_safe.
"""

from __future__ import annotations

import logging
from typing import Any, Callable

from common.teams_powerautomate_report import (
    ADAPTIVE_CARD_SCHEMA,
    ADAPTIVE_CARD_VERSION,
    build_power_automate_payload,
    post_to_power_automate,
    resolve_power_automate_webhook_url,
    text_block,
)

logger = logging.getLogger(__name__)

CARD_TITLE = "iSeller — Token refresh harian"


def post_teams_safe(label: str, fn: Callable[..., None], **kwargs: Any) -> None:
    try:
        fn(**kwargs)
        print(f"  Teams ({label}) sent.")
    except Exception as e:
        print(f"  WARNING: Teams ({label}) failed: {e}")


def send_teams_token_refresh_failed(
    *,
    error_type: str,
    error_message: str,
    dag_id: str,
    run_id: str,
    executed_at_display: str,
    webhook_url: str | None = None,
) -> None:
    url = webhook_url or resolve_power_automate_webhook_url()
    if not url:
        logger.warning("Teams iSeller token refresh: no webhook; skip.")
        return
    body = [
        text_block(CARD_TITLE, weight="Bolder", size="Large"),
        {
            "type": "Container",
            "style": "attention",
            "bleed": True,
            "spacing": "Medium",
            "items": [
                text_block(f"Refresh gagal — {error_type}", weight="Bolder"),
                text_block("Access token toko yang gagal tidak berubah (token lama dipakai sampai umurnya habis).",
                           is_subtle=True, spacing="Small"),
                text_block((error_message or "")[:600], is_subtle=True, spacing="Small"),
            ],
        },
        {
            "type": "FactSet",
            "spacing": "Medium",
            "facts": [
                {"title": "DAG", "value": dag_id},
                {"title": "Run ID", "value": run_id},
                {"title": "Executed at", "value": executed_at_display},
            ],
        },
    ]
    card = {"type": "AdaptiveCard", "$schema": ADAPTIVE_CARD_SCHEMA, "version": ADAPTIVE_CARD_VERSION, "body": body}
    post_to_power_automate(url, build_power_automate_payload(card))
