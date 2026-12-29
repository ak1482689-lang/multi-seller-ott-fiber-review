"""Local execution of explicit owner recovery commands, fenced from orders."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import uuid

from pymongo import ReturnDocument

from utils.jio_number_mode import in_flight_number_filter
from utils.jio_owner_login import INPUT_STATES, SOURCE, input_guard, open_command, utc
from workers.jio_web_api import JioWebError, SessionVault
from workers.jio_web_login import OwnerLoginRecovery


def process_owner_login(worker) -> bool:
    """True reserves this loop for recovery; False lets ordinary orders run."""
    collection = getattr(worker, "owner_logins", None)
    if collection is None:
        return False
    row = collection.find_one({"_id": "default", "source": SOURCE})
    if not row or row.get("device_id") != worker.config.device_id:
        return False
    now = datetime.now(timezone.utc)
    pending = row.get("command_state") in {"queued", "running"}
    active = row.get("state") in INPUT_STATES | {"fiber_link_required"}
    expired = (utc(row.get("expires_at")) or now) <= now
    if not pending and not active:
        return False
    if getattr(worker.config, "dry_run", True):
        return False
    if worker.acquire_device_lease() is None:
        return False
    try:
        if worker.jobs.find_one(in_flight_number_filter(), {"_id": 1}) is not None:
            collection.update_one({"_id": "default", "session_id": row["session_id"]},
                                  {"$set": {"blocked_reason": "active_order"}})
            return False
        if not pending and not expired:
            return True
        selector = {"_id": "default", "session_id": row["session_id"], "owner_id": row["owner_id"],
                    "command_id": row.get("command_id"), "command_state": row.get("command_state")}
        action = row.get("action")
        values = {}
        error = None
        if row.get("command_state") == "queued":
            try:
                values = open_command(worker.config.encryption_key, row, now=now)
            except ValueError:
                error = "invalid_owner_command"
        claimed = collection.find_one_and_update(selector, {"$set": {
            "command_state": "running", "claimed_at": now, "claimed_by": worker.config.worker_id,
        }, "$unset": {"command_ciphertext": "", "blocked_reason": ""}}, return_document=ReturnDocument.AFTER)
        if claimed is None:
            return False
        result = {"state": "failed"}
        recovery = OwnerLoginRecovery(SessionVault(Path(worker.config.web_session_path), worker.config.encryption_key))
        try:
            if error:
                pass
            elif row.get("command_state") == "running":
                # A process died after claim. Even if it died before sending,
                # the only safe restart action is GET reconciliation.
                if action == "link_verify":
                    result = recovery.link_finish()
                else:
                    result = recovery.status()
            elif action == "check":
                result = recovery.status()
            elif action == "cancel":
                result = recovery.cancel()
            elif not pending or expired:
                result = recovery.cancel()
                result["state"] = "expired"
            elif action == "start":
                result = recovery.start(values["mobile"], flow=values["flow"])
                if result.get("state") == "already_authenticated":
                    result["state"] = "connected"
            elif action == "verify":
                result = recovery.finish(values["otp"])
            elif action == "link":
                result = recovery.link_start()
            elif action == "link_verify":
                result = recovery.link_finish(values["otp"])
        except JioWebError as exc:
            error = exc.code
            if error in {"customer_otp_rejected", "invalid_otp"} and action in {"verify", "link_verify"}:
                result = {"state": "fiber_otp_required" if action == "link_verify" else "owner_otp_required"}
            else:
                result = {"state": {"web_session_expired": "expired", "web_login_manual": "website_required",
                    "provider_otp_limit": "rate_limited", "web_account_changed": "wrong_account"}.get(error, "manual_review")}
        except Exception:
            # Raw HTTP exceptions and provider bodies may contain credentials.
            error, result = "worker_login_error", {"state": "manual_review"}
        finally:
            values.clear()
        fields = {"state": result.get("state", "failed"), "command_state": "done", "updated_at": now,
                  "result_version": uuid.uuid4().hex, "error_code": error, "ui_token": uuid.uuid4().hex,
                  "input_kind": result.get("state") if result.get("state") in INPUT_STATES else None}
        for key in ("mobile_last4", "service_last4"):
            value = result.get(key)
            if isinstance(value, str) and len(value) <= 4 and value.isascii() and value.isdigit():
                fields[key] = value
        if type(result.get("expires_at")) in {int, float}:
            fields["expires_at"] = datetime.fromtimestamp(result["expires_at"], timezone.utc)
        elif fields["state"] in INPUT_STATES and not error:
            fields["expires_at"] = now + timedelta(minutes=5)
        fields["reserves_device"] = fields["state"] in INPUT_STATES | {"fiber_link_required"} or (
            fields["state"] == "manual_review" and (row.get("reserves_device") or action != "check"))
        if fields["state"] in INPUT_STATES:
            guard = input_guard({**row, **fields}, now=now)
            collection.update_one({"_id": guard["_id"]}, {"$set": {
                k: v for k, v in guard.items() if k != "_id"}}, upsert=True)
        collection.update_one({"_id": "default", "session_id": row["session_id"],
            "command_id": row.get("command_id"), "command_state": "running"},
            {"$set": fields, "$unset": {"command_ciphertext": ""}})
        return True
    finally:
        worker.release_device_lease()
