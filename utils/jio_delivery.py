"""Small, Jio-only cleanup for the body inside the standard final receipt."""
import re


def _without_delivery_heading(text: str) -> str:
    lines = []
    for line in text.splitlines():
        heading = line.strip().lstrip("🔐📄📝 ").strip("*_# ").casefold()
        if heading in {"delivery details", "delivery details:"}:
            continue
        lines.append(line)
    return "\n".join(lines).strip()


def compose_jio_delivery_details(template: str | None, account_details: str) -> str:
    """Preserve saved instructions, but show the Jio details and title once.

    Exact generated lines and the same app's standalone legacy refresh
    sentence are deduplicated. Distinct saved instructions are kept; this
    does not rewrite or delete templates.
    The surrounding notification supplies the one Delivery Details heading.
    """
    details = _without_delivery_heading(account_details)
    body = _without_delivery_heading(str(template or "").replace("{account}", details))
    current_refresh = re.search(
        r"^(JioHotstar|ZEE5|Hoichoi|SonyLIV|Jio OTT) access refresh is complete\.$",
        details, re.MULTILINE,
    )
    if current_refresh:
        # Replace only the old generated boilerplate for this same app. A
        # different app or a longer instruction containing it stays literal.
        legacy_refresh = re.compile(
            rf"{re.escape(current_refresh.group(1))} access was refreshed "
            r"on your registered mobile number\.?",
            re.IGNORECASE,
        )
        body = "\n".join(
            line for line in body.splitlines()
            if not legacy_refresh.fullmatch(line.strip())
        ).strip()
    if not body:
        return details
    if details and details not in body:
        body = f"{body}\n\n{details}"
    generated_lines = {line.strip() for line in details.splitlines() if line.strip()}
    seen = set()
    lines = []
    for line in body.splitlines():
        value = line.strip()
        if value in generated_lines:
            if value in seen:
                continue
            seen.add(value)
        if value or (lines and lines[-1].strip()):
            lines.append(line)
    return "\n".join(lines).strip()
