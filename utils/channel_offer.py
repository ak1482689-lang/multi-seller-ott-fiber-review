"""Private-chat checkout links for posts in a review or purchase channel."""

import re

from utils.keyboards import grid_kb, url_button


OFFER_PAYLOAD = re.compile(r"^offer_([0-9a-fA-F]{10}|[0-9a-fA-F]{24})_([A-Za-z0-9]{1,24})$")


def offer_payload(order: dict) -> str | None:
    service_id = str(order.get("service_id") or "")
    plan_id = str(order.get("plan_id") or "")
    payload = f"offer_{service_id}_{plan_id}"
    return payload if OFFER_PAYLOAD.fullmatch(payload) else None


def offer_markup(bot_username: str, order: dict):
    """A URL button, never a channel callback that edits a shared post."""
    username = str(bot_username or "").strip().lstrip("@")
    if not re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        return None
    payload = offer_payload(order)
    if not payload:
        return None
    return grid_kb([url_button(
        "🛒 Buy Now", f"https://t.me/{username}?start={payload}", pad=False,
    )], columns=1)


async def bot_offer_markup(bot, order: dict):
    if not offer_payload(order):
        return None
    username = getattr(bot, "username", None)
    if not username:
        try:
            username = (await bot.get_me()).username
        except Exception:
            return None
    return offer_markup(username, order)
