"""
utils/keyboards.py — ALL inline keyboards for the bot.

As of Telegram Bot API 9.4 (9 Feb 2026), InlineKeyboardButton/KeyboardButton
gained two REAL fields — this requires python-telegram-bot >=22.7 (see
requirements.txt):

  - style: 'primary' (blue) | 'success' (green) | 'danger' (red) — the ONLY
    three colors Telegram supports; no arbitrary/custom colors.
  - icon_custom_emoji_id: shows a custom emoji before the button text. Fixed
    bot actions use the verified IDs below directly from code. Only product
    services keep an admin-selected custom icon in Mongo.
"""
from telegram import CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup

# Let Telegram centre ordinary labels using their actual rendered width.
# Fixed-width invisible filler can wrap/clip in narrow multi-column buttons,
# especially when a neighbouring button has an unpadded custom emoji icon.
# Only deliberate full-width, single-column plan cards opt into pad_width.
BUTTON_PAD_WIDTH = 0
# Wider padding used only for the per-service plan buttons (see
# handlers/catalog.py::service_detail_callback) — those are always a single
# button per row already, so they're the one place a fuller stretch reads as
# "the plan card fills the screen" rather than a squished pill.
# Tuned against Telegram Web at a 412 px Android viewport. A larger value
# fills the row, but also makes long plan labels wrap around their invisible
# padding and look off-centre. 39 leaves room for Telegram's own horizontal
# inset, keeping common plan labels on one centred line at 412 px.
PLAN_BUTTON_PAD_WIDTH = 39

# Telegram clients render button text with CSS ``white-space: normal``. Plain
# leading/trailing spaces are therefore collapsed and do not make a short
# one-column button wider. U+2800 is visually blank but is not collapsed, so
# equal amounts on both sides can widen an explicitly sized plan card.
# Never put this padding around custom-icon labels: Telegram places the icon
# before ``text`` and leading filler would separate the Premium icon from its
# label. Those buttons are naturally centred by Telegram as one icon+text unit.
BUTTON_PAD_CHAR = "\u2800"

# These IDs came from the bot owner's Telegram Premium picker on 18 July 2026.
# Keep fixed UI icons in code so every action gets a stable, meaningful icon
# without an upload wizard. Product services may still override their coded
# fallback through the service-only `icon_emoji_id` field in Mongo.
PREMIUM_ICON_IDS = {
    "primary": "6201637616681489825",       # sparkle / general action
    "success": "6276085720796893665",       # check
    "danger": "6338896885901694217",        # thumbs down / reject
    "star": "6275953324135028739",          # star
    "profile": "6154699087334610255",       # heart / profile
    "users": "6154437446516871101",         # blue heart / users
    "support": "5974565221182741203",       # handshake
    "tickets": "6271582438997102724",       # attachment / ticket
    "apps": "6275872969591887000",          # shopping cart / services
    "orders": "5319185587276619437",        # incoming order
    "wallet": "6258131430354718903",        # purse
    "money": "6337027711839508720",         # money
    "checkin": "5319190934510904031",       # timer
    "referral": "6275878213746955453",      # link
    "qr_scan": "6275800058227071160",       # phone / scan
    "admin": "5316784240996654202",         # computer
    "settings": "6201747765412762005",      # settings sparkle
    "analytics": "5314695486731461965",     # trend up
    "coupon": "6152414418136208326",        # offer star
    "combos": "5316618030057267606",        # combo/menu
    "gift": "6276192588173154244",          # gift
    "staff": "6339053677977803424",         # approval/thumbs up
    "security": "6339164578328352187",      # protected/dark shield style
    "backup": "5317053698654870995",        # export/backup arrow
    "notifications": "6257898707551785373", # envelope
    "warning": "6273797005739299252",       # yellow warning/status
    "info": "6280758602265271025",          # information/pin
    "welcome": "6336565697912510423",       # celebration
    "launch": "6276279784599196845",        # rocket
    "back": "5316820778283442341",          # left arrow
    "next": "5314618508032614691",          # right arrow
    "up": "5314695486731461965",            # up arrow
    "down": "5314453632828055816",          # down arrow
    "buy": "6339054416712177543",           # money face / buy
    "confirm": "6253793848393207814",       # verified check
    "cancel": "6338896885901694217",        # thumbs down
    "active": "6276005757095776702",        # active status
    "inactive": "6276241469195949589",      # inactive status
    "featured": "6276281734514351165",      # featured star
    "pin": "6280758602265271025",           # details/pin
    "fire": "6280346633297203526",          # hot/flash
    "favorite": "6276189409897353982",      # heart on fire
    "add": "5974327494742909351",           # lightning / add action
    "edit": "5316708662457147834",          # forward/edit action
    "image": "5316594137154200720",         # phone/image
    "delivery": "6276279784599196845",      # rocket delivery
    "refund": "6219510556148109551",        # cash refund
    "message": "5319185587276619437",       # inbox/message
}

PREMIUM_ICON_BY_KEY = {
    "cart": PREMIUM_ICON_IDS["apps"],
    "price_list": PREMIUM_ICON_IDS["pin"],
    "orders": PREMIUM_ICON_IDS["orders"],
    "wallet": PREMIUM_ICON_IDS["wallet"],
    "support": PREMIUM_ICON_IDS["support"],
    "tickets": PREMIUM_ICON_IDS["tickets"],
    "checkin": PREMIUM_ICON_IDS["checkin"],
    "referral": PREMIUM_ICON_IDS["referral"],
    "profile": PREMIUM_ICON_IDS["profile"],
    "users": PREMIUM_ICON_IDS["users"],
    "currency": PREMIUM_ICON_IDS["money"],
    "qr_scan": PREMIUM_ICON_IDS["qr_scan"],
    "delete": PREMIUM_ICON_IDS["danger"],
    "admin": PREMIUM_ICON_IDS["admin"],
    "settings": PREMIUM_ICON_IDS["settings"],
    "analytics": PREMIUM_ICON_IDS["analytics"],
    "coupon": PREMIUM_ICON_IDS["coupon"],
    "combos": PREMIUM_ICON_IDS["combos"],
    "gift": PREMIUM_ICON_IDS["gift"],
    "staff": PREMIUM_ICON_IDS["staff"],
    "security": PREMIUM_ICON_IDS["security"],
    "backup": PREMIUM_ICON_IDS["backup"],
    "notifications": PREMIUM_ICON_IDS["notifications"],
    "warning": PREMIUM_ICON_IDS["warning"],
    "info": PREMIUM_ICON_IDS["info"],
    "welcome": PREMIUM_ICON_IDS["welcome"],
    "buy": PREMIUM_ICON_IDS["buy"],
    "confirm": PREMIUM_ICON_IDS["confirm"],
    "cancel": PREMIUM_ICON_IDS["cancel"],
    "back": PREMIUM_ICON_IDS["back"],
    "next": PREMIUM_ICON_IDS["next"],
    "add": PREMIUM_ICON_IDS["add"],
    "edit": PREMIUM_ICON_IDS["edit"],
    "image": PREMIUM_ICON_IDS["image"],
    "delivery": PREMIUM_ICON_IDS["delivery"],
    "featured": PREMIUM_ICON_IDS["featured"],
    "active": PREMIUM_ICON_IDS["active"],
    "inactive": PREMIUM_ICON_IDS["inactive"],
    "pin": PREMIUM_ICON_IDS["pin"],
    "fire": PREMIUM_ICON_IDS["fire"],
    "message": PREMIUM_ICON_IDS["message"],
    "refund": PREMIUM_ICON_IDS["refund"],
    "money": PREMIUM_ICON_IDS["money"],
}

ICON_KEYS = list(PREMIUM_ICON_BY_KEY)

# Known live services get a sensible coded fallback. An admin-selected service
# emoji always wins, so newly added services still use the manual service-only
# picker exactly as requested.
SERVICE_PREMIUM_ICON_IDS = {
    "youtube": "6276258146553959491",     # record/play-style icon
    "youtube premium": "6276258146553959491",
    "prime video": "6154409593653956339", # popcorn/video icon
    "amazon prime video": "6154409593653956339",
}

# Bot API 9.4 only accepts these three literal values for `style`.
VALID_STYLES = {"primary", "success", "danger"}

_PREFIX_ICON_KEY = {
    "🛒": "cart", "📋": "price_list", "🍔": "combos", "📦": "orders", "📥": "orders",
    "👛": "wallet", "💰": "money", "💸": "refund", "🤑": "buy",
    "🎫": "coupon", "🎟": "coupon", "🎟️": "coupon",
    "💬": "message", "✉": "message", "✉️": "message", "📩": "message",
    "🤝": "support", "❓": "support", "📅": "checkin", "⏳": "checkin",
    "🔗": "referral", "👤": "profile", "👥": "users", "👷": "staff",
    "🌐": "currency", "💵": "currency", "📷": "qr_scan", "📱": "qr_scan",
    "⚙": "settings", "⚙️": "settings", "💻": "admin", "📊": "analytics",
    "🎁": "gift", "🔒": "security", "🛡": "security", "🛡️": "security",
    "💾": "backup", "📤": "backup", "🗄": "backup", "🗄️": "backup",
    "📢": "notifications", "🔔": "notifications", "📣": "notifications",
    "⚠": "warning", "⚠️": "warning", "ℹ": "info", "ℹ️": "info",
    "🎉": "welcome", "👋": "welcome", "🤩": "welcome",
    "🚀": "delivery", "⭐": "star", "⭐️": "star", "🌟": "featured",
    "🔥": "fire", "❤️": "profile", "❤️‍🔥": "fire", "📌": "pin",
    "✅": "confirm", "✔": "confirm", "✔️": "confirm", "🟢": "active",
    "❌": "cancel", "✖": "cancel", "✖️": "cancel", "🗑": "delete",
    "🗑️": "delete", "☠": "delete", "☠️": "delete", "🚫": "cancel",
    "🛑": "cancel", "🔴": "inactive", "🧊": "inactive", "➕": "add",
    "▶": "next", "▶️": "next", "➡": "next", "➡️": "next",
    "⬅": "back", "⬅️": "back", "🔙": "back", "◀": "back", "◀️": "back",
    "⬆": "analytics", "⬆️": "analytics", "⬇": "inactive", "⬇️": "inactive",
    "🔁": "edit", "♻": "edit", "♻️": "edit", "📎": "tickets",
}

_LABEL_ICON_RULES = (
    ("qr scan", "qr_scan"), ("staff", "staff"), ("security", "security"),
    ("gift", "gift"), ("combo", "combos"), ("coupon", "coupon"),
    ("ticket", "tickets"), ("notification", "notifications"),
    ("broadcast", "notifications"), ("analytics", "analytics"),
    ("setting", "settings"), ("backup", "backup"), ("service", "cart"),
    ("order", "orders"), ("wallet", "wallet"), ("support", "support"),
    ("check-in", "checkin"), ("referral", "referral"), ("profile", "profile"),
    ("user", "users"), ("currency", "currency"), ("delete", "delete"),
    ("archive", "delete"), ("admin", "admin"), ("refund", "refund"),
    ("buy", "buy"), ("pay", "money"), ("complete", "confirm"),
    ("confirm", "confirm"), ("approve", "confirm"), ("reject", "cancel"),
    ("cancel", "cancel"), ("back", "back"), ("next", "next"),
    ("add", "add"), ("edit", "edit"), ("set image", "image"),
    ("delivery", "delivery"), ("featured", "featured"), ("toggle", "edit"),
    ("message", "message"), ("view detail", "pin"),
)


def _leading_symbol(text: str) -> tuple[str | None, str]:
    """Split a leading emoji/symbol token without an external emoji library."""
    prefix, separator, remainder = text.partition(" ")
    if not separator or any(char.isalnum() or char == "_" for char in prefix):
        return None, text
    if not any(ord(char) > 127 for char in prefix):
        return None, text
    return prefix, remainder


def _strip_leading_symbols(text: str) -> str:
    """Remove every consecutive leading fallback emoji token.

    Status rows can be built as ``✅ 📦 Process Orders``. Telegram supplies
    one Premium icon separately, so leaving the second fallback behind would
    render a normal + Premium double icon (notably in Staff Permissions).
    """
    visible = text
    while True:
        prefix, remainder = _leading_symbol(visible)
        if not prefix:
            return visible
        visible = remainder


def _semantic_icon_key(label: str, callback_data: str = "") -> str | None:
    """Resolve a stable action icon, preferring what the user can see.

    Permission callbacks commonly start with ``staff_perm`` even when the
    visible action is Orders, Tickets, QR, etc. Matching the label first keeps
    those buttons service-specific; callback data is only a fallback for
    deliberately generic labels.
    """
    for source in (label, callback_data):
        haystack = source.casefold().replace("_", " ").replace("-", " ")
        for needle, icon_key in _LABEL_ICON_RULES:
            if needle in haystack:
                return icon_key
    return None


def service_icon_id(service: dict) -> str | None:
    """Return manual service icon first, otherwise a known-name code fallback."""
    manual = str(service.get("icon_emoji_id") or "").strip()
    if manual:
        return manual
    normalized_name = " ".join(
        str(service.get("name") or "").casefold().replace("-", " ").replace("_", " ").split()
    )
    return SERVICE_PREMIUM_ICON_IDS.get(normalized_name)


def _coded_icon_for(prefix: str | None, icon_key: str | None, style: str | None) -> str | None:
    if icon_key and icon_key in PREMIUM_ICON_BY_KEY:
        return PREMIUM_ICON_BY_KEY[icon_key]
    if not prefix:
        return None
    prefix_key = _PREFIX_ICON_KEY.get(prefix)
    if prefix_key:
        return PREMIUM_ICON_BY_KEY.get(prefix_key, PREMIUM_ICON_IDS.get(prefix_key))
    return PREMIUM_ICON_IDS.get(style or "primary", PREMIUM_ICON_IDS["primary"])


def _center_button_label(text: str, width: int) -> str:
    """Pad a plain-text button symmetrically with non-collapsing blank glyphs."""
    missing = max(int(width) - len(text), 0)
    left = missing // 2
    right = missing - left
    return f"{BUTTON_PAD_CHAR * left}{text}{BUTTON_PAD_CHAR * right}"


def _normalize_button_label(text: str) -> str:
    """Normalize caller whitespace before resolving the separate button icon.

    Stored/dynamic names can contain surrounding spaces or line breaks. These
    must not displace a custom icon or stop fallback emoji detection. Generated
    plain-button width padding is applied afterwards and remains balanced.
    """
    return " ".join(text.replace(BUTTON_PAD_CHAR, " ").split())


def make_button(text: str, callback_data: str, style: str | None = None,
                 icon_key: str | None = None, button_emoji_ids: dict | None = None,
                 icon_custom_emoji_id: str | None = None,
                 pad: bool = True, pad_width: int = BUTTON_PAD_WIDTH,
                 pad_with_icon: bool = False) -> InlineKeyboardButton:
    """Build a single inline button, with real Bot API 9.4 color + custom-emoji-icon.

    - `style`: passed straight through to Telegram if it's one of
      VALID_STYLES. Safe to always pass — Telegram just falls back to its
      default look on clients too old to understand it.
    - `icon_custom_emoji_id` is reserved for an admin-selected service icon.
    - Fixed bot actions resolve a semantic Premium icon directly from code.
      `button_emoji_ids` remains in the signature only for compatibility with
      older callers/settings and is deliberately ignored.

    Ordinary buttons carry no artificial width filler; Telegram centres their
    actual visible content. Explicit pad_width still widens single-column plan
    cards. Custom-icon buttons are intentionally left unpadded so the
    Premium icon stays immediately beside its label; Telegram centres that
    icon+text unit itself. Consecutive normal fallback emojis are all stripped
    so only the Premium icon remains.
    """
    kwargs = {}
    if style in VALID_STYLES:
        kwargs["style"] = style
    text = _normalize_button_label(text)
    prefix, text_without_prefix = _leading_symbol(text)
    resolved_icon_key = icon_key or _semantic_icon_key(text_without_prefix, callback_data)
    emoji_id = icon_custom_emoji_id or _coded_icon_for(prefix, resolved_icon_key, style)
    if emoji_id:
        kwargs["icon_custom_emoji_id"] = emoji_id
    visible_text = _strip_leading_symbols(text) if emoji_id else text
    if not pad or (emoji_id and not pad_with_icon):
        label = visible_text
    else:
        label = _center_button_label(visible_text, pad_width)
    return InlineKeyboardButton(text=label, callback_data=callback_data, **kwargs)


def grid_kb(buttons: list[InlineKeyboardButton], columns: int = 2) -> InlineKeyboardMarkup:
    """Arrange a flat list of buttons into an N-column grid, preserving style/icon."""
    rows = [buttons[i:i + columns] for i in range(0, len(buttons), columns)]
    return InlineKeyboardMarkup(rows)


def url_button(text: str, url: str, pad: bool = True, *, style: str | None = None) -> InlineKeyboardButton:
    """Build a button that opens a URL directly (e.g. 'Talk to Admin' -> t.me/username)."""
    text = _normalize_button_label(text)
    prefix, visible_text = _leading_symbol(text)
    emoji_id = _coded_icon_for(prefix, _semantic_icon_key(visible_text, url), "primary")
    kwargs = {"icon_custom_emoji_id": emoji_id} if emoji_id else {}
    if style in VALID_STYLES:
        kwargs["style"] = style
    visible_text = _strip_leading_symbols(text) if emoji_id else text
    label = visible_text if (not pad or emoji_id) else _center_button_label(visible_text, BUTTON_PAD_WIDTH)
    return InlineKeyboardButton(text=label, url=url, **kwargs)


def add_row(kb: InlineKeyboardMarkup, row: list) -> InlineKeyboardMarkup:
    """Return a NEW InlineKeyboardMarkup with an extra row appended.

    Needed because python-telegram-bot v20+ stores `inline_keyboard` as an
    immutable tuple of tuples — calling `.append()` on it raises
    `AttributeError: 'tuple' object has no attribute 'append'`. Always use
    this helper (never `kb.inline_keyboard.append(...)`) to add a row.
    """
    if not row:
        return kb
    rows = [list(r) for r in kb.inline_keyboard]
    rows.append(list(row))
    return InlineKeyboardMarkup(rows)


def back_kb(callback: str, button_emoji_ids: dict | None = None) -> InlineKeyboardMarkup:
    btn = make_button("🔙 Back", callback, style="primary", icon_key="back", button_emoji_ids=button_emoji_ids)
    return InlineKeyboardMarkup([[btn]])


def confirm_kb(yes_cb: str, no_cb: str, button_emoji_ids: dict | None = None) -> InlineKeyboardMarkup:
    yes = make_button("✅ Confirm", yes_cb, style="success", icon_key="confirm",
                       button_emoji_ids=button_emoji_ids)
    no = make_button("❌ Cancel", no_cb, style="danger", icon_key="cancel",
                      button_emoji_ids=button_emoji_ids)
    return InlineKeyboardMarkup([[yes, no]])


def manual_delivery_buttons(order_id: str) -> list[InlineKeyboardButton]:
    """Direct manual-delivery actions used on every pending-order surface."""
    return [
        make_button(
            "⚡ Use Saved Template", f"order_delivery_saved:{order_id}", style="success",
        ),
        make_button(
            "✍️ Custom Delivery", f"order_delivery_custom:{order_id}", style="primary",
        ),
    ]


def order_admin_kb(order_id: str, button_emoji_ids: dict | None = None,
                   delivery_mode: str = "manual") -> InlineKeyboardMarkup:
    reject = make_button("❌ Reject", f"order_reject:{order_id}", style="danger",
                          icon_key="cancel", button_emoji_ids=button_emoji_ids)
    message = make_button("💬 Open Support Topic", f"order_msg:{order_id}", style="primary")
    view = make_button("🔍 View Details", f"order_view:{order_id}", style="primary")
    cancel = make_button("🛑 Cancel Order", f"order_cancel:{order_id}", style="danger")
    if delivery_mode == "manual":
        saved, custom = manual_delivery_buttons(order_id)
        return InlineKeyboardMarkup([[saved], [custom], [reject], [cancel], [message, view]])
    complete = make_button("✅ Complete", f"order_complete:{order_id}", style="success",
                           icon_key="confirm", button_emoji_ids=button_emoji_ids)
    return InlineKeyboardMarkup([[complete, reject], [cancel], [message, view]])


def order_action_kb(order_id: str, status: str, account_status: str | None = None,
                    show_account_details: bool = False,
                    delivery_mode: str = "manual",
                    shared_account_recovery: bool = False,
                    customer_profile_user_id: int | None = None,
                    show_support_topic: bool = True) -> InlineKeyboardMarkup:
    """Status-aware order action buttons — only offers actions that make sense
    for the order's current state, so an admin can't accidentally re-trigger
    Complete/Reject on an order that's already been finalized (which would
    double-consume stock and re-deliver credentials).

    account_status (only relevant once status == 'completed', see
    database/models.py::new_order): active | reported_dead | dead — the
    manual/reported-based Auto Account Checker (admin/orders.py)."""
    message = make_button("💬 Open Support Topic", f"order_msg:{order_id}", style="primary")
    rows = []
    if show_account_details:
        rows.append([
            make_button("🔐 Delivered Account Details", f"admin_order_delivery:{order_id}", style="primary")
        ])
    if customer_profile_user_id is not None:
        rows.append([url_button(
            "👤 Open Customer Profile",
            f"tg://user?id={int(customer_profile_user_id)}",
            pad=False,
        )])
    if status == "pending":
        if delivery_mode == "manual":
            saved, custom = manual_delivery_buttons(order_id)
            rows.extend([[saved], [custom]])
            rows.append([make_button(
                "❌ Reject", f"order_reject:{order_id}", style="danger",
            )])
        else:
            rows.append([
                make_button("✅ Complete", f"order_complete:{order_id}", style="success"),
                make_button("❌ Reject", f"order_reject:{order_id}", style="danger"),
            ])
        rows.append([make_button(
            "🛑 Cancel Order", f"order_cancel:{order_id}", style="danger",
        )])
    elif status in {"processing", "payment_pending"}:
        rows.append([make_button(
            "🛑 Cancel Order", f"order_cancel:{order_id}", style="danger",
        )])
    elif status == "completed":
        rows.append([make_button("💸 Refund", f"order_refund:{order_id}", style="danger")])
        if shared_account_recovery:
            rows.append([make_button(
                "♻️ Replace Shared Account for All Buyers",
                f"admin_shared_replace_order:{order_id}",
                style="success",
            )])
        if account_status == "reported_dead":
            rows.append([
                make_button("☠️ Confirm Dead", f"admin_mark_dead:{order_id}", style="danger"),
                make_button("🧹 Clear Dead Status", f"admin_mark_active:{order_id}", style="success"),
            ])
        elif account_status == "dead":
            rows.append([make_button("🧹 Clear Dead Status", f"admin_mark_active:{order_id}", style="success")])
        else:
            rows.append([make_button("☠️ Mark Dead", f"admin_mark_dead:{order_id}", style="danger")])
    if show_support_topic:
        rows.append([message])
    rows.append([make_button("🔙 Back to Orders", "admin_orders", style="primary", icon_key="back")])
    return InlineKeyboardMarkup(rows)


def rating_kb(order_id: str) -> InlineKeyboardMarkup:
    row1 = [make_button(f"{i} Star", f"rate:{order_id}:{i}",
                        icon_custom_emoji_id=PREMIUM_ICON_IDS["star"], pad=False) for i in (1, 2, 3)]
    row2 = [make_button(f"{i} Star", f"rate:{order_id}:{i}",
                        icon_custom_emoji_id=PREMIUM_ICON_IDS["star"], pad=False) for i in (4, 5)]
    return InlineKeyboardMarkup([row1, row2])


def crypto_networks_kb(usdt_networks: dict, callback_prefix: str = "crypto_net") -> InlineKeyboardMarkup:
    buttons = []
    for network, cfg in usdt_networks.items():
        enabled = bool(cfg.get("enabled"))
        status = "ON" if enabled else "OFF"
        buttons.append(make_button(
            f"{network} — {status}",
            f"{callback_prefix}:{network}",
            style="success" if enabled else "danger",
            icon_custom_emoji_id=PREMIUM_ICON_IDS["success" if enabled else "danger"],
        ))
    return grid_kb(buttons, columns=1)


def crypto_network_detail_kb(network: str) -> InlineKeyboardMarkup:
    toggle = make_button("🔁 Toggle On/Off", f"crypto_toggle:{network}", style="primary")
    edit_addr = make_button("✏️ Edit Address", f"crypto_edit_addr:{network}", style="primary")
    back = make_button("🔙 Back", "crypto_networks_menu", style="primary", icon_key="back")
    return InlineKeyboardMarkup([[toggle], [edit_addr], [back]])


def crypto_payment_options_kb(options: dict, callback_prefix: str = "topup_crypto_asset") -> InlineKeyboardMarkup:
    """Full-width asset/network picker used by Binance wallet top-ups."""
    buttons = [
        make_button(option["label"], f"{callback_prefix}:{option_id}", style="primary")
        for option_id, option in options.items()
    ]
    return grid_kb(buttons, columns=1)


def crypto_payment_picker_kb(options: dict, *, callback_prefix: str = "topup_crypto_asset",
                             navigation_prefix: str = "crypto_pick", stage: str = "routes",
                             back_callback: str | None = None) -> InlineKeyboardMarkup:
    """Priority routes, then configured currency -> exact network; no IO."""
    from utils.crypto_assets import onchain_payment_options_by_asset

    grouped = onchain_payment_options_by_asset(options)
    if stage == "routes":
        rows = [(options[key]["label"], f"{callback_prefix}:{key}")
                for key in ("USDT_BSC", "BINANCE_PAY") if key in options]
        if grouped:
            rows.append(("₿ Pay with Crypto", f"{navigation_prefix}:coins"))
    elif stage == "coins":
        if not grouped:
            raise ValueError("Crypto currencies are unavailable.")
        rows = [(asset, f"{navigation_prefix}:{asset}") for asset in grouped]
        back_callback = f"{navigation_prefix}:routes"
    elif stage in grouped:
        rows = [(option["label"], f"{callback_prefix}:{key}")
                for key, option in grouped[stage].items()]
        back_callback = f"{navigation_prefix}:coins"
    else:
        raise ValueError("This crypto currency is unavailable.")
    if back_callback:
        rows.append(("🔙 Back", back_callback))
    return grid_kb([make_button(label, data, style="primary") for label, data in rows], columns=1)


def crypto_copy_kb(amount: str, *, address: str | None = None,
                   memo: str | None = None, pay_id: str | None = None,
                   fallback_callback: str | None = None,
                   fallback_label: str = "✅ I've Paid — Submit Transaction ID") -> InlineKeyboardMarkup:
    """Native copy controls copy only the value, never its label or unit."""
    rows = [[InlineKeyboardButton("📋 Copy Amount", copy_text=CopyTextButton(text=amount))]]
    if address:
        rows[0].append(InlineKeyboardButton("📋 Copy Address", copy_text=CopyTextButton(text=address)))
    if memo:
        rows.append([InlineKeyboardButton("📋 Copy Memo", copy_text=CopyTextButton(text=memo))])
    if pay_id:
        rows.append([InlineKeyboardButton("📋 Copy Binance ID", copy_text=CopyTextButton(text=pay_id))])
    if fallback_callback:
        rows.append([make_button(fallback_label, fallback_callback, style="primary")])
    return InlineKeyboardMarkup(rows)


def main_menu_kb(is_admin: bool = False, button_emoji_ids: dict | None = None,
                 *, qr_scan_visible: bool = True,
                 service_search_enabled: bool = False) -> InlineKeyboardMarkup:
    """Exact main menu layout from spec §4."""
    b = None

    def label(fallback: str, text: str, icon_key: str) -> str:
        return f"{fallback} {text}"

    row1 = [
        make_button(label("🛒", "Services", "cart"), "menu_services", style="primary", icon_key="cart", button_emoji_ids=b),
        make_button(label("📦", "My Orders", "orders"), "menu_orders", style="primary", icon_key="orders", button_emoji_ids=b),
    ]
    row_prices = [
        make_button(label("📋", "View All Services & Prices", "price_list"), "menu_price_list", style="success", icon_key="price_list", button_emoji_ids=b),
    ]
    row2 = [
        make_button(label("👛", "My Wallet", "wallet"), "menu_wallet", style="primary", icon_key="wallet", button_emoji_ids=b),
        make_button(label("🎫", "Support", "support"), "menu_support", style="primary", icon_key="support", button_emoji_ids=b),
    ]
    row3 = [
        make_button(label("📅", "Daily Check-in", "checkin"), "menu_checkin", style="success", icon_key="checkin", button_emoji_ids=b),
        make_button(label("👥", "Referral", "referral"), "menu_referral", style="success", icon_key="referral", button_emoji_ids=b),
    ]
    row4 = [
        make_button(label("👤", "My Profile", "profile"), "menu_profile", style="primary", icon_key="profile", button_emoji_ids=b),
        make_button(label("🌐", "Currency", "currency"), "menu_currency", style="primary", icon_key="currency", button_emoji_ids=b),
    ]
    row_qr = [
        make_button(label("📷", "QR Scan Request", "qr_scan"), "menu_qr_scan", style="success", icon_key="qr_scan", button_emoji_ids=b),
    ]
    rows = [row1, row2, row3, row4]
    if service_search_enabled:
        rows.insert(1, [make_button("🔎 Search Services", "shop_search", style="primary")])
    from config import SHOP_PUBLIC_API_ENABLED
    if SHOP_PUBLIC_API_ENABLED:
        rows.append([make_button("🔑 API Access", "sau_home", style="primary", button_emoji_ids=b)])
    from config import STOREFRONTS_ENABLED
    if STOREFRONTS_ENABLED:
        rows.append([make_button("Create Your Bot", "storefront:home", style="primary", icon_key="cart")])
    if qr_scan_visible:
        rows.append(row_qr)
    rows.append(row_prices)
    if is_admin:
        rows.append([make_button(label("⚙️", "Admin Panel", "admin"), "menu_admin", style="primary", icon_key="admin", button_emoji_ids=b)])
    return InlineKeyboardMarkup(rows)


def admin_menu_kb(button_emoji_ids: dict | None = None,
                  permissions: set[str] | None = None) -> InlineKeyboardMarkup:
    """Admin panel root menu — 2-column grid, all blue primary + Back row."""
    items = [
        ("💳 Automatic UPI", "admin_upi_settings", "settings"),
        ("📦 Orders", "admin_orders", "orders"), ("🛒 Services", "admin_services", "catalog"),
        ("👷 My Work", "sw_queue:new:1", "orders"),
        ("🧰 Assigned Stock", "admin_assigned_stock", "stock"),
        ("🔐 Access Code Requests", "admin_assisted_requests:1", "owner_only"),
        ("👥 Users", "admin_users", "users_read"), ("📢 User Notifications", "admin_broadcast", "broadcast"),
        ("📊 Business Dashboard", "admin_analytics", "analytics"),
        ("⚙️ Settings", "admin_settings", "settings"),
        ("🎫 Coupons", "admin_coupons", "coupons"), ("💰 Wallet", "admin_wallet", "finance"),
        ("💸 Referral Withdrawals", "admin_referrals", "finance"),
        ("🎁 Combos", "admin_combos", "catalog"), ("💬 Support Group", "support_admin", "support"),
        ("📷 QR Requests", "admin_qr_scans", "orders"),
        ("🗃 Stock Vault", "admin_stock_vault", "catalog"),
        ("📱 Telegram Accounts", "admin_telegram_accounts", "staff"),
        ("🎬 YouTube Family Links", "admin_youtube_family", "owner_only"),
        ("🔌 Supplier APIs", "sp_home", "owner_only"),
        ("🔑 Shop API Access", "sa_home", "owner_only"),
        ("👷 Staff & Permissions", "admin_staff", "staff"),
        ("🔒 Security", "admin_security", "security"), ("💾 Backup", "admin_backup", "backup"),
        ("🔔 Notifications", "admin_notifications", "notifications"),
    ]
    if permissions is not None:
        items = [item for item in items if item[2] in permissions]
    buttons = [make_button(text, cb, style="primary", button_emoji_ids=button_emoji_ids)
               for text, cb, _ in items]
    kb = grid_kb(buttons, columns=2)
    kb = add_row(kb, [make_button("🔙 Back", "menu_main", style="primary", icon_key="back",
                                   button_emoji_ids=button_emoji_ids)])
    return kb


def currency_choose_kb(available_currencies: list[dict]) -> InlineKeyboardMarkup:
    """One button per configured currency, e.g. INR / USDT. Used both on
    first /start and from the '🌐 Currency' main-menu button."""
    flag = {"INR": "🇮🇳", "USDT": "💵", "USD": "💵"}
    buttons = [
        make_button(f"{flag.get(c['code'], '💱')} {c['code']} ({c['symbol']})",
                    f"set_currency:{c['code']}", style="primary")
        for c in available_currencies
    ]
    return grid_kb(buttons, columns=2)


def paginated_nav_row(page: int, total_pages: int, callback_prefix: str) -> list[InlineKeyboardButton]:
    """◀️ Prev / page indicator / Next ▶️ row, only rendered when total_pages > 1."""
    row = []
    if page > 1:
        row.append(make_button("◀️ Prev", f"{callback_prefix}:{page - 1}", pad=False))
    row.append(InlineKeyboardButton(f"{page}/{total_pages}", callback_data="noop"))
    if page < total_pages:
        row.append(make_button("▶️ Next", f"{callback_prefix}:{page + 1}", pad=False))
    return row
