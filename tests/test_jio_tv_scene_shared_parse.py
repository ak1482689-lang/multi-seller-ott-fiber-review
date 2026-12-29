"""A paired read shares work within one frame, never across observations."""

import pytest

from tests.test_jio_tv_location import scene as native_scene
from tests.test_jio_tv_observer import scene as editor_scene
from tests.test_jio_tv_scene import Source
from workers import jio_tv_location, jio_tv_observer, jio_tv_scene


def count_pixel_work(monkeypatch):
    decoded = []
    outlined = []
    decode = jio_tv_observer._picture
    outlines = jio_tv_observer._outline_rectangles

    def picture(png):
        image = decode(png)
        decoded.append(image)
        return image

    def rectangles(image):
        assert image is decoded[-1]
        outlined.append(image)
        return outlines(image)

    monkeypatch.setattr(jio_tv_observer, "_picture", picture)
    monkeypatch.setattr(jio_tv_observer, "_outline_rectangles", rectangles)
    return decoded, outlined


@pytest.mark.asyncio
async def test_paired_scene_reuses_a_single_decode_and_one_outline_pass(monkeypatch):
    source = Source()
    # Supply a native header as well as editor words, so both parsers ask to
    # check the focus. Pixels still match only the editor's calibrated outline.
    _, header = native_scene("home")
    source.words += header
    expected_native = jio_tv_location.parse_tv_location(source.image, source.words)
    expected_editor = jio_tv_observer.parse_tv_screen(source.image, source.words)
    decoded, outlined = count_pixel_work(monkeypatch)
    result = await source.observer().observe(after=99.0)
    assert result.native == expected_native and result.editor == expected_editor
    assert result.editor.focus == "keypad:0"
    assert len(decoded) == len(outlined) == 1
    assert outlined[0] is decoded[0]
    with pytest.raises(ValueError, match="closed image"):
        decoded[0].getpixel((0, 0))


@pytest.mark.asyncio
async def test_next_frame_never_inherits_previous_focus(monkeypatch):
    source = Source()
    decoded, outlined = count_pixel_work(monkeypatch)
    observer = source.observer()
    first = await observer.observe(after=99.0)
    source.image, source.words = editor_scene(focus=None)
    second = await observer.observe(after=first.observed_at)
    assert first.editor.focus == "keypad:0" and second.editor.focus == "unknown"
    assert len(decoded) == len(outlined) == 2
    assert decoded[0] is not decoded[1]


@pytest.mark.asyncio
async def test_loading_skips_outlines_and_unusable_frame_closes_pixels(monkeypatch):
    source = Source()
    decoded, outlined = count_pixel_work(monkeypatch)
    source.image, source.words = editor_scene(loading=True)
    observer = source.observer()
    result = await observer.observe(after=99.0)
    assert result.editor.outcome == "loading"
    source.words = []
    with pytest.raises(jio_tv_scene.TvSceneError, match="^tv_scene_unknown$"):
        await observer.observe(after=result.observed_at)
    assert len(decoded) == 2 and not outlined
    with pytest.raises(ValueError, match="closed image"):
        decoded[1].getpixel((0, 0))
