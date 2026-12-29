"""Consistent, privacy-aware Telegram user identity formatting for admins."""
from __future__ import annotations

import html


def direct_user_url(user_id: int) -> str:
    """Open a Telegram profile by numeric ID even when no username exists."""
    return f"tg://user?id={int(user_id)}"


def masked_user_id(user_id: int) -> str:
    """Show a recognizable ID without exposing the full customer chat ID."""
    digits = str(int(user_id))
    if len(digits) <= 2:
        return "•" * len(digits)
    visible = 2 if len(digits) >= 6 else 1
    return digits[:visible] + "•" * (len(digits) - visible * 2) + digits[-visible:]


def review_identity_html(user_id: int, full_name: str | None = None,
                         username: str | None = None, *, private: bool = True) -> str:
    """Buyer identity for review posts; never include a revealing profile link."""
    lines = []
    if private:
        lines.append(f"👤 Name: <b>{html.escape(str(full_name or 'Unknown'))}</b>")
        clean_username = str(username or "").strip().lstrip("@")
        if clean_username:
            lines.append(f"🔗 Username: @{html.escape(clean_username)}")
    lines.append(f"🆔 Chat ID: <code>{masked_user_id(user_id)}</code>")
    return "\n".join(lines)


def _markdown_escape(value: object) -> str:
    text = str(value if value not in (None, "") else "Unknown")
    text = text.replace("\\", "\\\\")
    for marker in ("_", "*", "[", "]", "`"):
        text = text.replace(marker, f"\\{marker}")
    return text


def admin_identity_markdown(user_id: int, full_name: str | None = None,
                            username: str | None = None,
                            *, id_label: str = "Chat ID") -> str:
    """Admin-safe identity block with a username-independent profile link."""
    clean_username = str(username or "").strip().lstrip("@")
    username_text = f"@{_markdown_escape(clean_username)}" if clean_username else "No username"
    numeric_id = int(user_id)
    return (
        f"👤 Name: {_markdown_escape(full_name or 'Unknown')}\n"
        f"🔗 Username: {username_text}\n"
        f"🆔 {id_label}: [{numeric_id}]({direct_user_url(numeric_id)})"
    )


def admin_identity_html(user_id: int, full_name: str | None = None,
                        username: str | None = None,
                        *, id_label: str = "Chat ID") -> str:
    """HTML equivalent for private audit-channel messages."""
    clean_username = str(username or "").strip().lstrip("@")
    username_text = f"@{clean_username}" if clean_username else "No username"
    numeric_id = int(user_id)
    return (
        f"👤 Name: <b>{html.escape(str(full_name or 'Unknown'))}</b>\n"
        f"🔗 Username: {html.escape(username_text)}\n"
        f'🆔 {html.escape(id_label)}: <a href="{direct_user_url(numeric_id)}">{numeric_id}</a>'
    )
