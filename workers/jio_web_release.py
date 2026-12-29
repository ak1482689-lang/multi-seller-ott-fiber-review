"""Explicit owner release of the already-confirmed API test; never send an OTP."""
from __future__ import annotations

import argparse
from pathlib import Path

from workers.jio_stb_worker import JioWorker, WorkerConfig, WorkerError
from workers.jio_web_api import JioWebApiClient, JioWebError, SessionVault
from utils.jio_number_mode import MODE_DOCUMENT_ID, in_flight_number_filter


def release_confirmed_test(worker, vault):
    if worker.acquire_device_lease() is None:
        raise WorkerError("device_busy", "Worker is busy; no API approval was changed.")
    try:
        request = worker.mode_control.find_one({"_id": MODE_DOCUMENT_ID}) or {}
        if request.get("desired_backend") != "web":
            raise WorkerError("web_backend_changed", "Request API mode first.")

        def guard():
            worker._require_device_input_owned()
            if worker.jobs.find_one(in_flight_number_filter(), {"_id": 1}) is not None:
                raise WorkerError("active_order", "An active order must finish before API release.")
            current = worker.mode_control.find_one({"_id": MODE_DOCUMENT_ID}) or {}
            if (current.get("desired_backend") != "web"
                    or current.get("revision") != request.get("revision")):
                raise WorkerError("web_backend_changed", "Mode request changed during validation.")

        guard()
        with vault.locked():
            with JioWebApiClient.from_vault(vault) as api:
                return api.approve_confirmed_test(before_save=guard)
    finally:
        worker.release_device_lease()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm", action="store_true", required=True)
    parser.parse_args(argv)
    config = WorkerConfig.from_env()
    worker = JioWorker(config)
    try:
        result = release_confirmed_test(worker, SessionVault(Path(config.web_session_path), config.encryption_key))
        print("Confirmed API test released after fresh bound-session checks. No OTP or number-change POST sent.")
        print("Registered mobile ..." + result["mobile_last4"] + "; Fiber service ..." + result["service_last4"])
        print("The existing requested API mode will be applied by the worker at idle.")
        return 0
    except (WorkerError, JioWebError) as exc:
        print(exc.code + ": release deferred; no OTP or number-change POST sent.")
        return 2
    finally:
        worker.client.close()


if __name__ == "__main__":
    raise SystemExit(main())
