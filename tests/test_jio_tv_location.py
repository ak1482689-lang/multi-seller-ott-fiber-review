"""Native TV location/readback qualification with synthetic media only."""
from importlib import import_module
from io import BytesIO

from PIL import Image, ImageDraw, ImageFont
import pytest

from workers.jio_tv_observer import TvWord


def api():
    return import_module("workers.jio_tv_location")


def scene(page, *, dy=0, extra_focus=False, number="+919000100004", loading=False, aha_selected=True,
          clear_glyphs=True):
    picture = Image.new("RGB", (1280, 720), (27, 27, 27))
    draw = ImageDraw.Draw(picture)
    words = []
    def word(text, x, y, width=100, height=18):
        words.append(TvWord(text, x, y+dy, width, height))
    if page == "apps":
        picture.paste((198, 205, 217), (0, 0, 1280, 720))
        word("Downloaded", 472, 38, 230, 31)
        word("Apps", 715, 39, 95, 36)
        word("aha", 319, 469, 24, 13)
        word("aha", 657, 155, 40, 19)
        draw.rectangle((642, 140+dy, 1237, 188+dy), fill=(239, 239, 239) if aha_selected else (216, 220, 227))
        draw.rectangle((653, 205+dy, 1226, 250+dy), fill=(216, 220, 227) if aha_selected else (239, 239, 239))
    else:
        for text, x, width in [("SEARCH", 54, 76), ("HOME", 196, 54), ("SETTINGS", 308, 90), ("HELP", 461, 47)]:
            word(text, x, 53, width, 14)
        if page == "home":
            word("Hello!", 664, 188, 127, 35)
            word("MyJio", 830, 255, 80, 27)
            focus = (164, 36, 280, 82)
        else:
            word("Profile", 155, 246, 62, 17)
            if page == "settings":
                focus = (294, 36, 412, 82)
            elif page == "profile_tile":
                focus = (54, 126, 330, 392)
            else:
                word("Profile", 773, 34, 85, 23)
                word("Registered", 796, 138, 79, 16)
                word("mobile", 881, 139, 48, 12)
                word("number", 935, 139, 56, 12)
                word(number, 1027, 139, 130, 14)
                if clear_glyphs:
                    font = ImageFont.load_default(size=12)
                    for index, character in enumerate(number):
                        draw.text((1027+index*10, 139+dy), character, fill="white", font=font, stroke_width=1)
                else:
                    draw.text((1027, 139+dy), number, fill="white")
                # Real row also has a trailing navigation chevron. It is not
                # a fourteenth character of the registered-number field.
                draw.line((1174, 139+dy, 1181, 146+dy, 1174, 153+dy), fill="white", width=2)
                focus = (768, 94, 1224, 194)
        draw.rectangle((focus[0], focus[1]+dy, focus[2], focus[3]+dy), outline=(39, 80, 170), width=3)
    if loading:
        word("Loading ...", 590, 340, 100, 20)
    if extra_focus:
        draw.rectangle((500, 550+dy, 780, 610+dy), outline=(39, 80, 170), width=3)
    output = BytesIO()
    picture.save(output, "PNG")
    return output.getvalue(), words


@pytest.mark.parametrize("dy", [0, 24])
@pytest.mark.parametrize("page,want_page,want_focus", [
    ("home", "myjio_home", "home"), ("settings", "myjio_settings", "settings"),
    ("profile_tile", "myjio_settings", "profile"),
    ("profile", "myjio_profile", "registered_mobile"),
    ("apps", "applications_list", "aha"),
])
def test_qualified_native_location_and_focus(page, want_page, want_focus, dy):
    png, words = scene(page, dy=dy)
    result = api().parse_tv_location(png, words)
    assert (result.page, result.focus) == (want_page, want_focus)
    assert result.registered_mobile == ("9000100004" if page == "profile" else None)
    assert result.aha_ready is (page == "apps")


@pytest.mark.parametrize("page", ["home", "settings", "profile_tile", "profile", "apps"])
def test_loading_cannot_be_claimed_as_a_ready_native_location(page):
    png, words = scene(page, loading=True)
    result = api().parse_tv_location(png, words)
    assert result.page == "unknown" and result.aha_ready is False


@pytest.mark.parametrize("page", ["home", "settings", "profile_tile", "profile"])
def test_unknown_competing_dialog_focus_blocks_native_location(page):
    png, words = scene(page, extra_focus=True)
    result = api().parse_tv_location(png, words)
    assert result.page == "unknown" and result.registered_mobile is None


def test_visible_aha_is_not_a_parked_aha_when_another_row_is_selected():
    png, words = scene("apps", aha_selected=False)
    result = api().parse_tv_location(png, words)
    assert result.aha_ready is False and result.focus != "aha"


@pytest.mark.parametrize("dy", [0, 24])
@pytest.mark.parametrize("damage", ["second_row", "partial", "overlay"])
def test_competing_or_incomplete_white_highlight_cannot_establish_aha_safe_point(dy, damage):
    png, words = scene("apps", dy=dy)
    with Image.open(BytesIO(png)) as original:
        picture = original.convert("RGB")
        draw = ImageDraw.Draw(picture)
        if damage == "second_row":
            draw.rectangle((653, 205+dy, 1226, 250+dy), fill=(239, 239, 239))
        elif damage == "partial":
            draw.rectangle((642, 140+dy, 1237, 188+dy), fill=(216, 220, 227))
            for x, y in ((900, 150), (1100, 150), (900, 175), (1100, 175)):
                draw.rectangle((x-2, y-2+dy, x+2, y+2+dy), fill=(239, 239, 239))
        else:
            draw.rectangle((642, 130+dy, 1237, 690+dy), fill=(239, 239, 239))
        output = BytesIO()
        picture.save(output, "PNG")
    result = api().parse_tv_location(output.getvalue(), words)
    assert result.aha_ready is False and result.focus != "aha"


@pytest.mark.parametrize("number", ["+91******1098", "1098", "+917654321O98"])
def test_masked_partial_or_ambiguous_profile_number_is_not_reconstructed(number):
    png, words = scene("profile", number=number)
    assert api().parse_tv_location(png, words).registered_mobile is None


def test_incomplete_profile_ocr_cannot_hide_still_visible_numeric_glyphs():
    png, words = scene("profile")
    words = [TvWord("+91765432109", word.x, word.y, word.width, word.height)
             if word.text == "+919000100004" else word for word in words]
    assert api().parse_tv_location(png, words).registered_mobile is None


def test_profile_number_is_private_in_the_returned_representation():
    png, words = scene("profile")
    assert "9000100004" not in repr(api().parse_tv_location(png, words))


def test_ambiguous_unqualified_font_projection_cannot_be_assumed_complete():
    png, words = scene("profile", clear_glyphs=False)
    assert api().parse_tv_location(png, words).registered_mobile is None
