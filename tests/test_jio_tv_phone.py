"""Phone launcher qualification with synthetic Android hierarchy only."""
from importlib import import_module
import xml.etree.ElementTree as ET

import pytest


def api():
    return import_module("workers.jio_tv_phone")


def hierarchy(page):
    root = ET.Element("hierarchy")
    def node(text="", desc="", bounds="[48,111][96,159]", resource="", clickable=False):
        return ET.SubElement(root, "node", {"package": "com.jio.home", "text": text,
            "content-desc": desc, "bounds": bounds, "resource-id": resource,
            "enabled": "true", "clickable": str(clickable).lower()})
    node(desc="Navigation back")
    if page == "remote":
        node("Back", bounds="[123,243][195,283]")
        node("Apps", bounds="[565,243][638,283]")
        node(resource="remote_dpad", bounds="[128,1008][592,1472]")
    elif page == "apps":
        node("Apps", "Apps", "[113,87][209,183]", clickable=True)
        node("Jio apps", bounds="[50,199][183,239]")
        node(bounds="[622,195][670,243]", clickable=True)
    elif page == "jio_apps":
        node("Jio apps", "Jio apps", "[120,87][254,183]", clickable=True)
        node("MyJio", bounds="[239,815][311,847]")
    return root


def shifted_apps_hierarchy():
    """Only observed public geometry, not a real/private hierarchy snapshot."""
    root = hierarchy("apps")
    next(node for node in root if node.get("text") == "Jio apps").set("bounds", "[50,487][183,527]")
    next(node for node in root if node.get("bounds") == "[622,195][670,243]").set("bounds", "[598,463][694,559]")
    return root


def test_demonstrated_shifted_section_uses_current_arrow_not_old_hardcoded_position():
    result = api().parse_launcher_ui(shifted_apps_hierarchy(), phone_size=(720, 1600), ime_visible=False)
    assert result.page == "apps" and result.phone_keyboard is False
    assert dict(result.controls) == {"jio_apps": (598, 463, 694, 559), "upper_back": (48, 111, 96, 159)}


@pytest.mark.parametrize("bounds,arrow_bounds", [
    ("[50,320][183,360]", "[598,296][694,392]"),
    ("[50,650][183,690]", "[598,626][694,722]"),
    ("[50,900][183,940]", "[598,876][694,972]"),
])
def test_unobserved_section_locations_are_not_generic_vertical_scaling(bounds, arrow_bounds):
    root = shifted_apps_hierarchy()
    next(node for node in root if node.get("text") == "Jio apps").set("bounds", bounds)
    next(node for node in root if node.get("bounds") == "[598,463][694,559]").set("bounds", arrow_bounds)
    assert api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False).page == "unknown"


@pytest.mark.parametrize("competing", ["heading", "arrow", "old_section"])
def test_shifted_section_still_rejects_competing_navigation_targets(competing):
    root = shifted_apps_hierarchy()
    if competing == "arrow":
        original = next(node for node in root if node.get("bounds") == "[598,463][694,559]")
        ET.SubElement(root, "node", {**original.attrib, "bounds": "[544,463][592,559]"})
    else:
        original = next(node for node in root if node.get("text") == "Jio apps")
        bounds = "[50,199][183,239]" if competing == "old_section" else "[220,487][350,527]"
        ET.SubElement(root, "node", {**original.attrib, "bounds": bounds})
    assert api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False).controls == ()


@pytest.mark.parametrize("obstruction", ["disabled", "hidden_parent", "foreign", "dialog", "ime"])
def test_shifted_page_does_not_weaken_existing_actionability_gates(obstruction):
    root = shifted_apps_hierarchy()
    arrow = next(node for node in root if node.get("bounds") == "[598,463][694,559]")
    if obstruction == "disabled":
        arrow.set("enabled", "false")
    elif obstruction == "foreign":
        arrow.set("package", "other.app")
    elif obstruction == "dialog":
        ET.SubElement(root, "node", {"class": "android.app.Dialog", "enabled": "true"})
    elif obstruction == "hidden_parent":
        root.remove(arrow)
        parent = ET.SubElement(root, "node", {"enabled": "true", "visible-to-user": "false"})
        parent.append(arrow)
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=obstruction == "ime")
    assert result.page == "unknown" and result.controls == ()


@pytest.mark.parametrize("page,action,bounds", [
    ("remote", "apps", (565, 243, 638, 283)),
    ("apps", "jio_apps", (622, 195, 670, 243)),
    ("jio_apps", "myjio", (239, 815, 311, 847)),
    ("apps", "upper_back", (48, 111, 96, 159)),
    ("jio_apps", "upper_back", (48, 111, 96, 159)),
])
def test_observed_launcher_pages_expose_only_their_qualified_controls(page, action, bounds):
    result = api().parse_launcher_ui(hierarchy(page), phone_size=(720, 1600), ime_visible=False)
    assert result.page == page
    assert dict(result.controls)[action] == bounds
    assert result.phone_keyboard is False


@pytest.mark.parametrize("ime", [True, None, 0, 1, "false"])
def test_unknown_or_visible_ime_never_authorizes_launcher_controls(ime):
    result = api().parse_launcher_ui(hierarchy("remote"), phone_size=(720, 1600), ime_visible=ime)
    assert result.page == "unknown" and result.controls == ()


@pytest.mark.parametrize("size", [(1080, 2400), (1600, 720), (True, 1600), (720, 1599)])
def test_changed_phone_layout_requires_requalification_instead_of_scaling(size):
    result = api().parse_launcher_ui(hierarchy("apps"), phone_size=size, ime_visible=False)
    assert result.page == "unknown" and result.controls == ()


@pytest.mark.parametrize("alteration", ["wrong_package", "disabled", "outside", "malformed", "duplicate"])
def test_unqualified_myjio_target_cannot_produce_a_launch_action(alteration):
    root = hierarchy("jio_apps")
    target = next(node for node in root if node.get("text") == "MyJio")
    if alteration == "wrong_package":
        target.set("package", "other.app")
    elif alteration == "disabled":
        target.set("enabled", "false")
    elif alteration == "outside":
        target.set("bounds", "[239,815][731,847]")
    elif alteration == "malformed":
        target.set("bounds", "[239,815][239,847]")
    else:
        ET.SubElement(root, "node", target.attrib.copy())
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
    assert result.page == "unknown" and result.controls == ()


def test_competing_app_chevrons_do_not_silently_pick_the_first():
    root = hierarchy("apps")
    arrow = next(node for node in root if node.get("bounds") == "[622,195][670,243]")
    ET.SubElement(root, "node", {**arrow.attrib, "bounds": "[674,195][718,243]"})
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
    assert result.page == "unknown" and result.controls == ()


def test_old_remote_dpad_under_a_new_apps_page_does_not_override_current_page():
    root = hierarchy("apps")
    ET.SubElement(root, "node", {"package": "com.jio.home", "enabled": "true",
        "resource-id": "remote_dpad", "bounds": "[128,1008][592,1472]"})
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
    assert result.page == "unknown" and result.controls == ()


def test_unrelated_customer_text_is_not_retained_in_the_readout():
    root = hierarchy("remote")
    ET.SubElement(root, "node", {"text": "private-other-content", "package": "com.jio.home"})
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
    assert result.page == "remote"
    assert "private-other-content" not in repr(result)


@pytest.mark.parametrize("kind", ["android.app.Dialog", "android.widget.PopupWindow"])
def test_visible_same_package_modal_obstruction_hides_underlying_launcher_controls(kind):
    root = hierarchy("jio_apps")
    ET.SubElement(root, "node", {"package": "com.jio.home", "class": kind,
        "bounds": "[0,200][720,1600]", "enabled": "true"})
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
    assert result.page == "unknown" and result.controls == ()


@pytest.mark.parametrize("blocked_attribute", ["enabled", "visible-to-user"])
def test_disabled_or_hidden_ancestor_cannot_authorize_myjio_child_control(blocked_attribute):
    root = hierarchy("jio_apps")
    target = next(node for node in root if node.get("text") == "MyJio")
    root.remove(target)
    wrapper = ET.SubElement(root, "node", {"package": "com.jio.home", "class": "android.widget.FrameLayout",
        "bounds": "[0,200][720,1600]", blocked_attribute: "false"})
    wrapper.append(target)
    result = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
    assert result.page == "unknown" and result.controls == ()
