"""Explicit owner-only live test harness; default invocation sends no SMS.

Uses the existing shared device fence, even though the test sends no ADB input.
No purchase, TV activation or customer order is created by this harness.
"""
from __future__ import annotations

import argparse
import getpass
from pathlib import Path
import time

from dotenv import load_dotenv
from pymongo.errors import PyMongoError

from utils.jio_number_mode import in_flight_number_filter
from workers.jio_stb_worker import JioWorker, WorkerConfig, WorkerError
from workers.jio_web_api import JioWebApiClient, JioWebError, SessionVault, _mobile


def report_timings(api, label, report):
    events = getattr(api, "timings", None)
    if not isinstance(events, list):
        return
    totals = {}
    for event in events:
        totals[event["stage"]] = totals.get(event["stage"], 0) + event.get("elapsed_ms", 0)
    report(label + " timing breakdown: " + str({key: round(value, 2) for key, value in totals.items()}))
    for event in events:
        if event["stage"] == "http":
            report("HTTP " + event["method"] + " " + event["endpoint"] + ": " +
                   str(event["elapsed_ms"]) + " ms; status=" + str(event["status"]) +
                   "; dispatch_ms=" + str(event.get("dispatch_ms")) +
                   "; cache_age=" + str(event.get("cache_age_seconds")) +
                   "; cache_hit=" + str(event.get("cache_hit")))
        elif event["stage"] == "profile_observation":
            report("Profile sample " + str(event["attempt"]) +
                   ": target_confirmed=" + str(event["target_confirmed"]))


def reset_timings(api):
    if isinstance(getattr(api, "timings", None), list):
        api.timings.clear()


def run_test(worker, vault, mobile, expected_current, *, close_reviewed=False,
             check_wrong=False, preserve_request_context=False,
             read_otp=getpass.getpass, report=print):
    mobile, expected_current = _mobile(mobile), _mobile(expected_current)
    if mobile == expected_current:
        raise JioWebError("web_test_close_blocked")
    if worker.acquire_device_lease() is None:
        raise WorkerError("device_busy", "Live test deferred: the shared worker is busy.")
    try:
        if worker.jobs.find_one(in_flight_number_filter(), {"_id": 1}) is not None:
            raise WorkerError("active_order", "Live test deferred: an existing order is in progress.")
        with vault.locked():
            def guard():
                worker._require_device_input_owned()

            with JioWebApiClient.from_vault(vault) as api:
                guard()
                if close_reviewed:
                    reviewed = api.close_test_attempt(expected_current)
                    report("Old ad-hoc test preserved in encrypted history: " + reviewed["disposition"])
                result = api.check_session()
                if api._checked_mobile != expected_current:
                    raise JioWebError("web_account_changed")
                report("Bound service ..." + result["service_last4"] + "; current number ..." + result["mobile_last4"])
                reset_timings(api)
                start = time.monotonic()
                outcome = api.request_otp(mobile, before_input=guard, before_submit=guard)
                report("OTP request: " + outcome + "; elapsed_ms=" + str(round((time.monotonic() - start) * 1000)))
                report_timings(api, "OTP request", report)
                original_proof = api.session.get("api_number_change_verified") is True
                def verify_code(code, **kwargs):
                    try:
                        # The normal client now preserves the request using
                        # its durable service/cookie/order binding. Do not
                        # monkeypatch account checks, including post-checks.
                        return api.verify_otp(mobile, code, **kwargs)
                    finally:
                        if preserve_request_context and api.session.get("api_number_change_verified") is True:
                            api.session["diagnostic_number_change_confirmed"] = True
                            api.session["api_number_change_verified"] = original_proof
                            api._save()

                if preserve_request_context:
                    report("Request-preserving diagnostic: normal client checks remain; production API proof unchanged.")
                otp = read_otp("Enter the fresh six-digit Jio number-change OTP: ")
                if not isinstance(otp, str) or len(otp) != 6 or not otp.isascii() or not otp.isdigit():
                    raise JioWebError("invalid_otp")
                guard()  # never verify after the test's device fence expired
                if check_wrong:
                    # Know the genuine code first; never accidentally choose
                    # that same code as the deliberately incorrect one.
                    wrong = "000000" if otp != "000000" else "111111"
                    reset_timings(api)
                    start = time.monotonic()
                    try:
                        verify_code(wrong, before_input=guard, before_submit=guard, poll_attempts=1)
                    except JioWebError as exc:
                        if exc.code != "customer_otp_rejected":
                            report("Wrong-OTP protocol evidence: " + str(getattr(api, "last_mutation_metadata", {})))
                            raise
                        report("Wrong-OTP protocol evidence: " + str(getattr(api, "last_mutation_metadata", {})))
                        report("Explicit wrong OTP rejection confirmed; elapsed_ms=" + str(round((time.monotonic() - start) * 1000)))
                    else:
                        # Do not proceed on an unexpected accepted wrong code.
                        raise JioWebError("web_response_invalid")
                    finally:
                        report_timings(api, "Wrong OTP", report)
                reset_timings(api)
                start = time.monotonic()
                try:
                    verify_code(otp, before_input=guard, before_submit=guard,
                                after_submit=lambda: report("Verification acknowledged; elapsed_ms=" +
                                    str(round((time.monotonic() - start) * 1000)) +
                                    "; full profile confirmation still required."))
                except JioWebError:
                    report("Correct-OTP protocol evidence: " + str(getattr(api, "last_mutation_metadata", {})))
                    raise
                finally:
                    report_timings(api, "Correct OTP", report)
                report("Target confirmed from full profile; elapsed_ms=" + str(round((time.monotonic() - start) * 1000)))
            # A new client must independently confirm session reuse, not just
            # the earlier client's cached response or an acknowledgement.
            guard()
            with JioWebApiClient.from_vault(vault) as fresh:
                result = fresh.check_session()
                if fresh._checked_mobile != mobile:
                    raise JioWebError("web_update_pending")
                report("Fresh-client session reuse confirmed; registered number ..." + result["mobile_last4"])
                return result
    finally:
        worker.release_device_lease()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="Explicit authorization to request SMS and change the owned account's number")
    parser.add_argument("--mobile", required=True)
    parser.add_argument("--expected-current", required=True)
    parser.add_argument("--close-reviewed-test", action="store_true")
    parser.add_argument("--check-wrong-otp", action="store_true")
    parser.add_argument("--preserve-request-context", action="store_true", help="Explicit diagnostic website sequence only; cannot unlock production API")
    args = parser.parse_args(argv)
    if not args.live:
        print("No live action performed. Explicit --live and owned test numbers are required.")
        return 2
    load_dotenv(Path.cwd() / ".env.worker", override=False)
    load_dotenv(override=False)
    worker = None
    try:
        config = WorkerConfig.from_env()
        worker = JioWorker(config)
        vault = SessionVault(Path(config.web_session_path), config.encryption_key)
        run_test(worker, vault, args.mobile, args.expected_current,
                 close_reviewed=args.close_reviewed_test, check_wrong=args.check_wrong_otp,
                 preserve_request_context=args.preserve_request_context)
        return 0
    except (JioWebError, WorkerError) as exc:
        print(exc.code + ": " + str(exc))
        return 2
    except PyMongoError:
        print("database_unavailable: Live test stopped safely; no database details were printed.")
        return 2
    except KeyboardInterrupt:
        print("Live test stopped; the shared worker fence was released. Pending test state was preserved.")
        return 130
    finally:
        if worker is not None:
            worker.client.close()


if __name__ == "__main__":
    raise SystemExit(main())
