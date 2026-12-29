"""TV-only keypad rules; synthetic values, no phone/OBS/provider I/O."""
import importlib

import pytest


def api():
    return importlib.import_module("workers.jio_tv_keypad")


@pytest.mark.parametrize("value,start,want,end", [
    ("34", 0, ("RIGHT",) * 3 + ("OK", "RIGHT", "OK"), 4),
    ("01", 0, ("RIGHT",) * 10 + ("OK",) + ("LEFT",) * 9 + ("OK",), 1),
    ("90", 9, ("OK", "RIGHT", "OK"), 10),
    ("10", 10, ("LEFT",) * 9 + ("OK",) + ("RIGHT",) * 9 + ("OK",), 10),
    ("5", 5, ("OK",), 5),
    ("9", 10, ("LEFT", "OK"), 9),
])
def test_digits_use_shortest_nonwrapping_path_and_carry_focus(value, start, want, end):
    plan = api().plan_digits(value, start)
    assert plan.keys == want
    assert plan.final_position == end
    assert plan.digit_count == len(value)


def test_clear_returns_to_delete_and_presses_only_observed_character_count():
    plan = api().plan_clear(10, 6)
    assert plan.keys == ("LEFT",) * 10 + ("OK",) * 6
    assert plan.final_position == 0
    assert plan.digit_count == 0


def test_empty_field_needs_no_clear_or_focus_roundtrip():
    plan = api().plan_clear(7, 0)
    assert plan.keys == ()
    assert plan.final_position == 7


@pytest.mark.parametrize("value", ["", "12345678901", "12 34", "12\n34", "12;34", "１２３", "١٢٣", None, 123, True])
def test_invalid_values_are_rejected_without_echoing_private_input(value):
    module = api()
    with pytest.raises(ValueError) as failure:
        module.plan_digits(value)
    assert str(failure.value) == "Invalid TV keypad digits"


@pytest.mark.parametrize("position", [-1, 11, True, 0.5, "0", None])
def test_unknown_or_invalid_focus_cannot_generate_input(position):
    with pytest.raises(ValueError, match="Invalid TV keypad position"):
        api().plan_digits("4", position)


@pytest.mark.parametrize("count", [-1, 11, True, 1.5, "6", None])
def test_clear_count_must_be_a_bounded_known_integer(count):
    with pytest.raises(ValueError, match="Invalid TV keypad clear count"):
        api().plan_clear(0, count)


def test_plan_representation_does_not_publish_input_or_key_stream():
    plan = api().plan_digits("654321")
    assert repr(plan) == "KeypadPlan(final_position=1, digit_count=6)"
    assert "keys=" not in repr(plan)


@pytest.mark.parametrize("page,text,want", [
    ("otp", "Authentication failed", "otp_rejected"),
    ("otp", "  AUTHENTICATION\nFAILED  ", "otp_rejected"),
    ("number", "Authentication failed", "unknown"),
    ("number", "Existing number and new number can not be same", "same_number"),
    ("number", "Existing number and new number cannot be same", "same_number"),
    ("otp", "Existing number and new number can not be same", "unknown"),
    ("otp", "OTP has been sent successfully to the registered number", "otp_sent"),
    ("number", "OTP has been sent successfully", "unknown"),
    ("otp", "Registered mobile number updated successfully", "updated"),
    ("number", "Registered mobile number updated successfully", "unknown"),
    ("otp", "OTP has expired", "otp_expired"),
    ("otp", "OTP expired", "otp_expired"),
    ("otp", "OTP will expire in 15 minutes", "unknown"),
    ("otp", "OTP has not been sent successfully", "unknown"),
    ("otp", "Loading... OTP has been sent successfully", "loading"),
    ("otp", "Loading... Registered mobile number updated successfully", "loading"),
    ("otp", "Authentication failed. Registered mobile number updated successfully", "unknown"),
    ("otp", "Authentication failed. OTP has expired", "unknown"),
    # The old sent banner remains on this real page when a new code is rejected.
    ("otp", "OTP has been sent successfully Authentication failed", "otp_rejected"),
    ("otp", "OTP has been sent successfully OTP expired", "otp_expired"),
    ("otp", "OTP has been sent successfully Registered mobile number updated successfully", "updated"),
    ("profile", "Registered mobile number updated successfully", "unknown"),
    ("otp", "", "unknown"),
    ("otp", None, "unknown"),
])
def test_outcomes_are_contextual_and_rejection_is_never_assumed_expired(page, text, want):
    assert api().classify_outcome(page, text) == want
