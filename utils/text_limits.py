"""Telegram text-size helpers based on UTF-16 code-unit limits."""

TELEGRAM_TEXT_LIMIT = 4096
TELEGRAM_SAFE_TEXT_LIMIT = 3500


def telegram_text_units(value: str) -> int:
    """Return the length Telegram uses for message text and entity offsets."""
    return len(str(value or "").encode("utf-16-le")) // 2


def split_telegram_text(value: str, limit: int = TELEGRAM_SAFE_TEXT_LIMIT) -> list[str]:
    """Split without dropping content, including astral emoji characters."""
    if limit < 2:
        raise ValueError("Telegram text chunk limit must be at least 2")
    text = str(value or "")
    if not text:
        return [""]

    chunks: list[str] = []
    current: list[str] = []
    current_units = 0
    for character in text:
        character_units = 2 if ord(character) > 0xFFFF else 1
        if current and current_units + character_units > limit:
            chunks.append("".join(current))
            current = []
            current_units = 0
        current.append(character)
        current_units += character_units
    if current:
        chunks.append("".join(current))
    return chunks


def truncate_telegram_text(value: str, limit: int = TELEGRAM_SAFE_TEXT_LIMIT,
                           suffix: str = "\n…") -> str:
    """Return a prefix that always fits within the requested Telegram limit."""
    text = str(value or "")
    if telegram_text_units(text) <= limit:
        return text
    suffix_units = telegram_text_units(suffix)
    if suffix_units >= limit:
        return split_telegram_text(suffix, limit)[0]

    allowed = limit - suffix_units
    prefix: list[str] = []
    used = 0
    for character in text:
        character_units = 2 if ord(character) > 0xFFFF else 1
        if used + character_units > allowed:
            break
        prefix.append(character)
        used += character_units
    return "".join(prefix) + suffix
