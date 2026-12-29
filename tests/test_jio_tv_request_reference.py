"""Pure accepted-request references; no journal, job, device or provider IO."""
from dataclasses import FrozenInstanceError
from importlib import import_module

import pytest


INTENT_ID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"


def api():
    # Keep feature absence a valid-body RED, not a collection-time import error.
    return import_module("workers.jio_tv_request_reference")


def metadata():
    return {"schema": 1, "intent_id": INTENT_ID, "action": "generate_otp",
            "otp_generation": 2, "otp_expiry_requeues": 0}


@pytest.mark.parametrize("action", ["generate_otp", "resend_otp"])
def test_positional_and_keyword_references_serialize_exact_five_fields(action):
    module = api()
    positional = module.TvOtpRequestRef(1, INTENT_ID, action, 2, 0)
    keyword = module.TvOtpRequestRef(schema=1, intent_id=INTENT_ID, action=action,
                                    otp_generation=2, otp_expiry_requeues=0)
    expected = {"schema": 1, "intent_id": INTENT_ID, "action": action,
                "otp_generation": 2, "otp_expiry_requeues": 0}

    assert positional == keyword
    assert positional.to_metadata() == expected
    assert keyword.to_metadata() == expected


@pytest.mark.parametrize("generation,counter", [(0, 0), (2, 1), (2**80, 2**80)])
def test_metadata_parser_preserves_nonnegative_integer_coordinates(generation, counter):
    module = api()
    saved = {"schema": 1, "intent_id": INTENT_ID, "action": "resend_otp",
             "otp_generation": generation, "otp_expiry_requeues": counter}

    reference = module.TvOtpRequestRef.from_metadata(saved)

    assert reference.schema == 1
    assert reference.intent_id == INTENT_ID
    assert reference.action == "resend_otp"
    assert reference.otp_generation == generation
    assert reference.otp_expiry_requeues == counter
    assert reference.to_metadata() == saved


def test_metadata_input_and_each_serialization_are_independent_snapshots():
    module = api()
    saved = metadata()
    reference = module.TvOtpRequestRef.from_metadata(saved)
    serialized = reference.to_metadata()
    saved["intent_id"] = "f" * 64
    saved["otp_generation"] = 90
    serialized["action"] = "resend_otp"
    serialized["otp_expiry_requeues"] = 1
    serialized["mobile_ciphertext"] = "synthetic-private-mobile"

    assert reference.to_metadata() == {
        "schema": 1, "intent_id": INTENT_ID, "action": "generate_otp",
        "otp_generation": 2, "otp_expiry_requeues": 0,
    }
    assert reference.to_metadata() is not reference.to_metadata()


@pytest.mark.parametrize("field", ["schema", "intent_id", "action", "otp_generation", "otp_expiry_requeues"])
def test_reference_fields_cannot_be_changed_after_validation(field):
    reference = api().TvOtpRequestRef(1, INTENT_ID, "generate_otp", 2, 0)

    with pytest.raises(FrozenInstanceError):
        setattr(reference, field, None)


def test_reference_representation_hides_all_reference_fields():
    reference = api().TvOtpRequestRef(1, INTENT_ID, "resend_otp", 43891, 72943)

    assert repr(reference) == "TvOtpRequestRef()"


class IntLeaf(int):
    pass


class StringLeaf(str):
    pass


INVALID_LEAVES = [
    ("schema", None), ("schema", True), ("schema", False), ("schema", 0),
    ("schema", 2), ("schema", 1.0), ("schema", "1"), ("schema", IntLeaf(1)),
    ("intent_id", None), ("intent_id", True), ("intent_id", 1),
    ("intent_id", []), ("intent_id", {}), ("intent_id", ""),
    ("intent_id", "a" * 63), ("intent_id", "a" * 65),
    ("intent_id", "A" * 64), ("intent_id", "g" * 64),
    ("intent_id", "a" * 64 + "\n"), ("intent_id", " " + "a" * 64),
    ("intent_id", "０" * 64), ("intent_id", StringLeaf(INTENT_ID)),
    ("action", None), ("action", True), ("action", 1), ("action", []),
    ("action", {}), ("action", ""), ("action", "submit_otp"),
    ("action", "Generate_otp"), ("action", "generate_otp "),
    ("action", StringLeaf("generate_otp")),
    ("otp_generation", None), ("otp_generation", True), ("otp_generation", False),
    ("otp_generation", -1), ("otp_generation", 0.0), ("otp_generation", 2.0),
    ("otp_generation", "2"), ("otp_generation", []), ("otp_generation", IntLeaf(2)),
    ("otp_expiry_requeues", None), ("otp_expiry_requeues", True),
    ("otp_expiry_requeues", False), ("otp_expiry_requeues", -1),
    ("otp_expiry_requeues", 0.0), ("otp_expiry_requeues", 1.0),
    ("otp_expiry_requeues", "1"), ("otp_expiry_requeues", {}),
    ("otp_expiry_requeues", IntLeaf(0)),
]


@pytest.mark.parametrize("field,value", INVALID_LEAVES)
@pytest.mark.parametrize("from_metadata", [False, True])
def test_constructor_and_parser_reject_wrong_type_or_invalid_leaf(field, value, from_metadata):
    module = api()
    values = metadata()
    values[field] = value

    with pytest.raises(module.TvRequestReferenceError, match="^tv_request_reference_invalid$") as caught:
        if from_metadata:
            module.TvOtpRequestRef.from_metadata(values)
        else:
            module.TvOtpRequestRef(**values)

    assert caught.value.code == "tv_request_reference_invalid"


@pytest.mark.parametrize("missing", ["schema", "intent_id", "action", "otp_generation", "otp_expiry_requeues"])
def test_metadata_parser_does_not_default_missing_fields(missing):
    module = api()
    values = metadata()
    del values[missing]

    with pytest.raises(module.TvRequestReferenceError, match="^tv_request_reference_invalid$"):
        module.TvOtpRequestRef.from_metadata(values)


@pytest.mark.parametrize("extra", ["job_id", "mobile_ciphertext", "otp_ciphertext", "qualification_id", "private-extra"])
def test_metadata_parser_rejects_additional_fields_without_echoing_values(extra):
    module = api()
    values = metadata()
    values[extra] = "synthetic-private-extra-value"

    with pytest.raises(module.TvRequestReferenceError, match="^tv_request_reference_invalid$") as caught:
        module.TvOtpRequestRef.from_metadata(values)

    assert "synthetic-private-extra-value" not in str(caught.value)
    assert "synthetic-private-extra-value" not in repr(caught.value)


@pytest.mark.parametrize("value", [None, True, 1, "synthetic-private-input", [], (), {},
                                  [("schema", 1)]])
def test_metadata_parser_rejects_non_records_and_empty_records(value):
    module = api()

    with pytest.raises(module.TvRequestReferenceError, match="^tv_request_reference_invalid$"):
        module.TvOtpRequestRef.from_metadata(value)


@pytest.mark.parametrize("field", ["intent_id", "action"])
def test_invalid_private_leaf_never_appears_in_sanitized_error(field):
    module = api()
    values = metadata()
    values[field] = "synthetic-private-job-mobile-otp-value"

    with pytest.raises(module.TvRequestReferenceError) as caught:
        module.TvOtpRequestRef.from_metadata(values)

    assert str(caught.value) == "tv_request_reference_invalid"
    assert "synthetic-private-job-mobile-otp-value" not in repr(caught.value)
