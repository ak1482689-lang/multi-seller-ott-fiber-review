"""Conservative recognition of the demonstrated TV layout using synthetic pixels."""
import importlib
from io import BytesIO

from PIL import Image, ImageDraw
import pytest


def api():
    return importlib.import_module("workers.jio_tv_observer")


def scene(page="otp", focus="keypad:0", *, digits="654321", extra_focus=None, toast=None, loading=False):
    module = api()
    picture = Image.new("RGB", (1280, 720), (27, 27, 27))
    draw = ImageDraw.Draw(picture)
    words = []
    def word(text, x, y, width=100, height=20):
        words.append(module.TvWord(text, x, y, width, height))
    word("Update registered mobile number", 185, 60, 480, 30)
    if page == "otp":
        word("OTP has been sent successfully", 429, 183, 380, 18)
        word("Please enter the same OTP below", 470, 209, 340, 18)
        word("Resend OTP", 936, 297, 120, 18)
        word("Submit", 575, 510, 64, 18)
        field = (333, 270, 880, 338)
        y, dx = 378, 0
        controls = {"input": (328, 264, 885, 344), "resend": (913, 269, 1077, 339),
                    "submit": (476, 475, 737, 562)}
    else:
        word("Generate OTP", 574, 459, 133, 18)
        field = (400, 218, 880, 286)
        y, dx = 326, 26
        controls = {"input": (392, 210, 889, 293), "generate": (509, 423, 770, 511)}
    draw.rectangle(field, fill=(51, 57, 66))
    if digits:
        draw.text((field[0] + 25, field[1] + 25), digits, fill="white")
        word(digits, field[0] + 25, field[1] + 25, len(digits) * 12, 20)
    word("Delete", 268 + dx, y + 16, 51, 18)
    controls["keypad:0"] = (239 + dx, y - 2, 347 + dx, y + 48)
    for index, label in enumerate("1234567890", 1):
        x = 366 + dx + round((index - 1) * 61.5)
        word(label, x + 23, y + 16, 10, 18)
        controls[f"keypad:{index}"] = (x - 2, y - 2, x + 58, y + 48)
    for label, bounds in controls.items():
        if label.startswith("keypad:"):
            draw.rectangle((bounds[0] + 4, bounds[1] + 4, bounds[2] - 4, bounds[3] - 4), fill=(51, 57, 66))
    # Normal Submit/Generate is bright blue even when NOT selected.
    action = controls["submit" if page == "otp" else "generate"]
    draw.rectangle((action[0] + 10, action[1] + 10, action[2] - 10, action[3] - 10), fill=(0, 104, 255))
    for selected in [focus, extra_focus]:
        if selected is not None:
            draw.rectangle(controls[selected], outline=(39, 80, 170), width=3)
    if toast:
        word(toast, 300, 620, 720, 25)
    if loading:
        word("Loading ...", 590, 345, 100, 20)
    output = BytesIO()
    picture.save(output, "PNG")
    return output.getvalue(), words


@pytest.mark.parametrize("page,focus", [
    ("otp", "keypad:0"), ("otp", "keypad:1"), ("otp", "keypad:10"),
    ("otp", "submit"), ("otp", "resend"), ("otp", "input"),
    ("number", "keypad:0"), ("number", "keypad:1"), ("number", "keypad:10"),
    ("number", "generate"),
])
def test_selected_outline_not_always_blue_action_fill_determines_focus(page, focus):
    value = "9000100004" if page == "number" else "654321"
    png, words = scene(page, focus, digits=value)
    result = api().parse_tv_screen(png, words)
    assert result.page == page
    assert result.focus == focus
    assert result.entry_digits == value
    assert result.tv_keyboard is False


def test_empty_field_is_observed_not_assumed_from_missing_ocr_words():
    png, words = scene(digits="")
    result = api().parse_tv_screen(png, words)
    assert result.entry_digits == ""
    png, words = scene(digits="654321")
    words = [word for word in words if word.text != "654321"]
    assert api().parse_tv_screen(png, words).entry_digits is None


@pytest.mark.parametrize("recognized", ["65432", "64321", "6"])
def test_partial_ocr_does_not_hide_visible_unrecognized_digits(recognized):
    module = api()
    png, words = scene(digits="654321")
    words = [module.TvWord(recognized, word.x, word.y, word.width, word.height)
             if word.text == "654321" else word for word in words]
    assert module.parse_tv_screen(png, words).entry_digits is None


@pytest.mark.parametrize("digits", ["6O4321", "１２３４５６", "1234567"])
def test_ambiguous_non_ascii_or_too_long_field_is_not_silently_corrected(digits):
    png, words = scene(digits=digits)
    assert api().parse_tv_screen(png, words).entry_digits is None


def test_multiple_or_missing_focus_outlines_return_unknown_focus():
    for focus, extra in [(None, None), ("keypad:0", "submit")]:
        png, words = scene(focus=focus, extra_focus=extra)
        assert api().parse_tv_screen(png, words).focus == "unknown"


@pytest.mark.parametrize("shape", ["diagonal", "short_outline"])
def test_blue_shape_without_calibrated_rectangular_edges_is_not_focus(shape):
    png, words = scene(focus=None)
    with Image.open(BytesIO(png)) as original:
        changed = original.convert("RGB")
        draw = ImageDraw.Draw(changed)
        if shape == "diagonal":
            draw.line((239, 376, 347, 426), fill=(39, 80, 170), width=3)
        else:
            draw.rectangle((239, 388, 347, 416), outline=(39, 80, 170), width=3)
        output = BytesIO()
        changed.save(output, "PNG")
    assert api().parse_tv_screen(output.getvalue(), words).focus == "unknown"


def test_unrecognized_foreground_outline_invalidates_underlying_keypad_focus():
    png, words = scene()
    with Image.open(BytesIO(png)) as original:
        changed = original.convert("RGB")
        ImageDraw.Draw(changed).rectangle((500, 560, 780, 610), outline=(39, 80, 170), width=3)
        output = BytesIO()
        changed.save(output, "PNG")
    result = api().parse_tv_screen(output.getvalue(), words)
    assert result.focus == "unknown"
    assert result.tv_keyboard is None


def test_unknown_layout_or_missing_keypad_does_not_claim_keyboard_closed():
    png, words = scene()
    for filtered in [[], [word for word in words if word.text != "Delete"],
                     [word for word in words if word.text != "Submit"]]:
        result = api().parse_tv_screen(png, filtered)
        assert result.page == "unknown"
        assert result.focus == "unknown"
        assert result.tv_keyboard is None


@pytest.mark.parametrize("toast,want", [("Authentication failed", "otp_rejected"), ("OTP has expired", "otp_expired")])
def test_provider_toast_is_scoped_separately_from_old_sent_banner(toast, want):
    png, words = scene(toast=toast)
    assert api().parse_tv_screen(png, words).outcome == want


def test_loading_blocks_focus_even_if_old_toast_or_sent_banner_remains():
    png, words = scene(toast="Authentication failed", loading=True)
    result = api().parse_tv_screen(png, words)
    assert result.outcome == "loading"
    assert result.focus == "unknown"


def test_same_number_toast_is_not_generic_success_or_otp_expiry():
    png, words = scene("number", "generate", digits="9000100004",
                       toast="Existing number and new number can not be same")
    assert api().parse_tv_screen(png, words).outcome == "same_number"


def test_scoped_fields_do_not_leak_in_repr():
    png, words = scene()
    assert "654321" not in repr(api().parse_tv_screen(png, words))
    assert "654321" not in repr(next(word for word in words if word.text == "654321"))


def test_wrong_resolution_malformed_png_or_out_of_bounds_word_fails_closed():
    module = api()
    png, words = scene()
    with pytest.raises(module.TvObservationError, match="tv_image_invalid"):
        module.parse_tv_screen(b"not-png", words)
    for word in [module.TvWord("Delete", -1, 1, 2, 2), module.TvWord("Delete", 1, 1, float("nan"), 2)]:
        with pytest.raises(module.TvObservationError, match="tv_words_invalid"):
            module.parse_tv_screen(png, words + [word])
    output = BytesIO()
    Image.new("RGB", (640, 360)).save(output, "PNG")
    with pytest.raises(module.TvObservationError, match="tv_image_unqualified"):
        module.parse_tv_screen(output.getvalue(), [])


def test_recorded_otp_layout_offset_keeps_field_and_keypad_focus_together():
    module = api()
    png, words = scene("otp", "keypad:6")
    with Image.open(BytesIO(png)) as original:
        shifted = Image.new("RGB", (1280, 720), (27, 27, 27))
        shifted.paste(original, (0, -24))
        output = BytesIO()
        shifted.save(output, "PNG")
    words = [module.TvWord(word.text, word.x, word.y - 24, word.width, word.height) for word in words]
    result = module.parse_tv_screen(output.getvalue(), words)
    assert result.page == "otp" and result.focus == "keypad:6"
    assert result.entry_digits == "654321"


def test_number_keypad_missing_ocr_digits_still_requires_all_eleven_visible_keys():
    module = api()
    png, words = scene("number", "keypad:1", digits="9000100004")
    words = [word for word in words if word.text not in set("1234567890")]
    result = module.parse_tv_screen(png, words)
    assert result.page == "number" and result.focus == "keypad:1"
    with Image.open(BytesIO(png)) as original:
        broken = original.convert("RGB")
        ImageDraw.Draw(broken).rectangle((700, 330, 745, 370), fill=(27, 27, 27))
        output = BytesIO()
        broken.save(output, "PNG")
    assert module.parse_tv_screen(output.getvalue(), words).page == "unknown"


def test_old_otp_banner_without_yet_visible_resend_button_is_still_otp_page():
    module = api()
    png, words = scene("otp", "input", digits="")
    words = [word for word in words if word.text != "Resend OTP"]
    assert module.parse_tv_screen(png, words).page == "otp"


def test_loading_overlay_in_the_input_region_is_not_filtered_out_as_private_text():
    module = api()
    png, words = scene("otp", "submit")
    words.append(module.TvWord("Loading ...", 590, 300, 90, 20))
    result = module.parse_tv_screen(png, words)
    assert result.outcome == "loading" and result.focus == "unknown"


@pytest.mark.asyncio
async def test_cancelling_ocr_does_not_release_a_bitmap_still_owned_by_native_operation():
    import asyncio
    module = api()
    await_owned = module._await_owned
    started, finish = asyncio.Event(), asyncio.Event()
    events = []
    async def operation():
        started.set()
        await finish.wait()
        events.append("native-finished")
        return "result"
    async def owner():
        try:
            return await await_owned(operation())
        finally:
            events.append("bitmap-closed")
    task = asyncio.create_task(owner())
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert events == [] and not task.done()
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert events == ["native-finished", "bitmap-closed"]
