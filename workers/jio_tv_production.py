"""Explicit local source-pinned TV composition; ordinary startup stays Normal.

Admission is a private Windows-user protected file outside the checkout. It
contains physical bindings and source hashes, never a test number or OTP. An
owner mode request alone is not admission. No source discovery from chat, no
private acceptance jobs, and no replacement app activation implementation.
"""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time
from uuid import uuid4

from workers.jio_app_focus_launcher import _read_cipher, _unprotect_current_user
from workers.jio_tv_order_lane import TvOrderLane, TvOrderLaneError

_PURPOSE = "jio-tv-single-production-lane/v1"


def source_inventory(root):
    root = Path(root).resolve(strict=True)
    names = {p.relative_to(root).as_posix() for p in (root / "workers").glob("jio_*.py")}
    names.update(p.relative_to(root).as_posix() for p in (root / "utils").glob("jio_*.py"))
    names.add("workers/__init__.py")
    if not {"workers/jio_tv_production.py", "workers/jio_stb_worker.py",
            "workers/jio_tv_order_lane.py", "workers/jio_app_focus_launcher.py"} <= names:
        raise TvOrderLaneError()
    return names


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise TvOrderLaneError()
        result[key] = value
    return result


def load_admitted_tv_setup(path, digest, *, root=None, decrypt=_unprotect_current_user):
    """Load only the exact operator-selected protected file and source set."""
    try:
        root = Path(__file__).resolve().parent.parent if root is None else Path(root).resolve(strict=True)
        path = Path(path)
        if path.resolve(strict=True).is_relative_to(root):
            raise ValueError
        cipher = _read_cipher(path)
        if type(digest) is not str or hashlib.sha256(cipher).hexdigest() != digest:
            raise ValueError
        raw = decrypt(cipher)
        if type(raw) is not bytes or not 1 <= len(raw) <= 32768:
            raise ValueError
        manifest = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs)
        if (type(manifest) is not dict or set(manifest) != {
                "purpose", "schema", "state", "owner_approved", "qualified_at",
                "physical_binding", "source_name", "ocr_python", "ocr_dependencies", "source_sha256"}
                or manifest["purpose"] != _PURPOSE or type(manifest["schema"]) is not int
                or manifest["schema"] != 1 or manifest["state"] != "qualified"
                or manifest["owner_approved"] is not True):
            raise ValueError
        qualified = datetime.fromisoformat(manifest["qualified_at"])
        if qualified.tzinfo is None or qualified > datetime.now(timezone.utc):
            raise ValueError
        from workers.jio_tv_native_runtime import TvNativePhysicalBinding
        binding = TvNativePhysicalBinding(**manifest["physical_binding"])
        binding.require_valid()
        hashes = manifest["source_sha256"]
        if type(hashes) is not dict or set(hashes) != source_inventory(root):
            raise ValueError
        files = []
        for name, expected in hashes.items():
            source = root / name
            if (type(expected) is not str or source.is_symlink()
                    or not source.resolve(strict=True).is_relative_to(root)
                    or hashlib.sha256(source.read_bytes()).hexdigest() != expected):
                raise ValueError
            files.append((source, expected))
        def authority(expected):
            try:
                return (expected is binding
                    and hashlib.sha256(_read_cipher(path)).hexdigest() == digest
                    and source_inventory(root) == set(hashes)
                    and all(hashlib.sha256(p.read_bytes()).hexdigest() == h for p, h in files))
            except Exception:
                return False
        if authority(binding) is not True:
            raise ValueError
        return TvProductionSetup(binding=binding, authority=authority, source_name=manifest["source_name"],
            ocr_python=manifest["ocr_python"], ocr_dependencies=manifest["ocr_dependencies"])
    except Exception:
        raise TvOrderLaneError() from None


class TvProductionSetup:
    def __init__(self, *, binding, authority, source_name, ocr_python, ocr_dependencies):
        from workers.jio_tv_native_runtime import TvNativePhysicalBinding
        if (type(binding) is not TvNativePhysicalBinding or not callable(authority)
                or type(source_name) is not str or not 1 <= len(source_name) <= 256):
            raise TvOrderLaneError()
        binding.require_valid()
        python, dependencies = Path(ocr_python), Path(ocr_dependencies)
        if (not python.is_absolute() or not python.is_file() or python.is_symlink()
                or not dependencies.is_absolute() or not dependencies.is_dir() or dependencies.is_symlink()):
            raise TvOrderLaneError()
        self.binding, self.authority, self.source_name = binding, authority, source_name
        # Cold Windows OCR imports happen before any scene is sampled. Give
        # that greeting its own budget; keep recognition and frame ages strict.
        self.ocr = {"timeout": 10, "startup_timeout": 90,
                    "python_executable": python, "dependency_dir": dependencies}

    def install(self, worker):
        from workers.jio_obs_order_reset import ObsOrderOptions, ObsOrderPreparation, ObsResetSession, reset_capture
        from workers.jio_tv_activation_executor import TvBoundedExistingActivationBuilder
        from workers.jio_tv_apps_decoder import TvAppsFrameDecoder
        from workers.jio_tv_freshness import TvFunctionalFreshnessPolicy
        from workers.jio_tv_gallery_pixels import parse_gallery_launch_pixels
        from workers.jio_tv_input_journal import TvInputJournal
        from workers.jio_tv_native_ports import TvNativePortBuilder
        from workers.jio_tv_native_runtime import TvNativeJobFactory
        from workers.jio_tv_native_scene import TvNativeSceneSession
        from workers.jio_tv_obs import ObsSettings
        if (worker.config.dry_run is not False or self.authority(self.binding) is not True
                or worker.config.device_id != self.binding.device_id
                or hashlib.sha256(worker.config.phone_serial.encode()).hexdigest() != self.binding.phone_serial_sha256
                or getattr(worker.config, "obs_order_reset_enabled", False) is not True
                or worker._tv_runtime_factory is not None or worker._tv_journal is not None):
            raise TvOrderLaneError()
        options = ObsOrderOptions.from_environment()
        if options.source_name != self.source_name:
            raise TvOrderLaneError()
        # Python 3.11 Windows monotonic() can share a coarse tick for two
        # sequential native acquisitions. Strict PRE < image < POST ordering
        # needs a high-resolution monotonic clock, not rounded/rebased times.
        # Pass this SAME clock through every source/phone/controller adapter.
        clock, utc = time.perf_counter, lambda: datetime.now(timezone.utc)
        # Owner-approved bounded functional window for this TV composition.
        # Native watchdogs and original provider/customer deadlines remain
        # independent; neither observations nor retries renew them.
        policy = TvFunctionalFreshnessPolicy(self.binding.qualification_id,seconds=20)
        self.settings = ObsSettings.from_config(options.websocket_config)
        self.policy, self.clock = policy, clock
        from workers.jio_tv_standby import TvStandbyService
        journal = TvInputJournal(worker.jobs, worker.device_leases,
                                 worker.db["jio_tv_production_intents"], clock=utc)
        standby = TvStandbyService(self,journal,worker.db['jio_tv_production_standby'],blank_editor=True,
                                   checkpoint_only=True)
        builder = TvNativePortBuilder(clock=clock, utc_clock=utc,
            prepared_phone_taps=True, phone_keyboard_back=True, resend_navigation=True,
            coalesced_request_reads=True, builtin_foreground_checks=True,
            functional_input_waits=True, coalesced_verify_reads=True, otp_input_keypad_down=True,
            retry_user_active=True, refresh_launcher_dispatch=True, restore_phone_remote=True,
            # Reuse the qualified first-focus route with restored45ms typing.
            # Exact FULL number readback remains mandatory before Generate.
            verify_first_number_digit=False, reuse_registered_number=False,direct_standby_editor=True,
            phone_only_launcher_reads=True,
            standby_offer=lambda w,scope:standby.store(w).offer(scope))
        factory = TvNativeJobFactory(binding=self.binding, obs_settings=self.settings,
            scene_factory=lambda **options:TvNativeSceneSession(retry_expired_read=True,**options),
            source_name=self.source_name, authority=self.authority, prepare_ports=builder,
            clock=clock, utc_clock=utc, visual_phone=True, visual_compact=True,
            visual_window_bundle=True, three_phase_visual=True, bounded_scene_reads=True,
            raw_phone_image=True, allow_phone_keyboard=True, separate_phone_warmup=True,
            freshness_policy=policy, obs_png_quality=80, ocr_options=self.ocr,
            decode_gallery=lambda png: parse_gallery_launch_pixels(png, ime_visible=False),
            decode_app_frame=TvAppsFrameDecoder(qualification_id=self.binding.qualification_id),
            prepare_activation_ports=TvBoundedExistingActivationBuilder(clock=clock,coalesced_ownership_reads=True,
                max_phase_seconds=300))
        from workers.jio_tv_activation_guard_read import ensure_history_read_index
        ensure_history_read_index(journal)
        # Existing once-per-order capture preparation, now source-UUID bound.
        # No blind toggle retries and no different source/settings are accepted.
        binding = self.binding
        class BoundResetSession(ObsResetSession):
            def source(self, expected=None):
                source = super().source(expected)
                if source.uuid != binding.source_uuid:
                    raise TvOrderLaneError("tv_screen_unqualified")
                return source
        self.reset = lambda guard, **kw: reset_capture(options, guard, session_factory=BoundResetSession, **kw)
        preparation = ObsOrderPreparation(worker.jobs, options=options,
            runner=lambda _options, guard, **kw: self.reset(guard, **kw))
        lane = TvOrderLane(factory=factory, journal=journal, authority=self.authority,
                           mode_probe=self.probe, clock=utc)
        worker._tv_journal, worker._tv_runtime_factory = journal, factory
        worker._tv_order_lane, worker._obs_order_preparation = lane, preparation
        worker._tv_standby = standby

    def probe(self, worker, binding):
        """Public phone entry + fresh paired read; no TV key/number/OTP."""
        from workers.jio_tv_async_owner import TvAsyncOwner
        from workers.jio_tv_native_scene import TvNativeSceneBinding, TvNativeSceneSession
        from workers.jio_tv_phone_state import PhoneSnapshotBinding
        from workers.jio_tv_read_authority import TvNativeReadAuthority
        from workers.jio_tv_scene_read_bracket import TvSceneReadBracket
        from workers.jio_tv_guard_read import read_native_guard
        from utils.jio_owner_login import reserves_device
        from workers.jio_stb_worker import JIOHOME_PACKAGE
        expiry = {"value": None}
        token = worker._device_fencing_token
        config, device = worker.config, worker.device
        def guard():
            if (binding is not self.binding or self.authority(binding) is not True
                    or worker.config is not config or worker.device is not device
                    or worker._device_fencing_token != token):
                raise TvOrderLaneError()
            lease, recovery = read_native_guard(worker.device_leases, worker.owner_logins,
                device_id=binding.device_id, owner=config.worker_id, token=token)
            now = datetime.now(timezone.utc)
            until = lease.get("lease_until") if type(lease) is dict else None
            until = until.replace(tzinfo=timezone.utc) if isinstance(until, datetime) and until.tzinfo is None else until
            if (not isinstance(until, datetime) or until <= now
                    or 'focus_drain_state' in lease or 'tv_native_drain_state' in lease
                    or reserves_device(recovery, now=now)
                    or recovery and recovery.get('command_state') == 'queued'):
                raise TvOrderLaneError("lease_lost")
            expiry["value"] = until
            return True
        guard()
        if worker._number_switch_block_reason(token) is not None:
            raise TvOrderLaneError("device_busy")
        # RemoteShortcutActivity requires an app-internal permission on the
        # current JioHome build. Use its PUBLIC launcher rather than trying to
        # bypass that permission or guessing an internal activity. Remote is
        # accepted only by the ensuing actual paired visual recognition.
        if device.foreground_package() != JIOHOME_PACKAGE:
            guard()
            device.resume_package(JIOHOME_PACKAGE)
            guard()
        self.reset(guard)
        phone = PhoneSnapshotBinding("production-probe-" + uuid4().hex, "probe-" + uuid4().hex,
                                     binding.device_id, worker.config.phone_serial, binding.boot_id)
        scene_binding = TvNativeSceneBinding(binding.qualification_id, binding.source_uuid, phone)
        authority = TvNativeReadAuthority(binding=scene_binding, guard=guard)
        read = TvSceneReadBracket(binding=scene_binding, authority=authority,
            # Full source/physical checks are guard() at both read boundaries.
            # Intermediate callbacks grant no input and must stay local.
            local_scope=lambda expected: (expected is scene_binding and worker.config is config
                and worker.device is device and worker._device_fencing_token == token),
            lease_until=lambda: expiry["value"], clock=self.clock,
            utc_clock=lambda: datetime.now(timezone.utc), freshness_policy=self.policy)
        session = TvNativeSceneSession(binding=scene_binding, obs_settings=self.settings,
            source_name=self.source_name, adb_path=worker.config.adb_path, authority=authority,
            ocr_options=self.ocr, clock=self.clock, visual_phone=True, visual_compact=True,
            visual_window_bundle=True, three_phase_visual=True, raw_phone_image=True,
            allow_phone_keyboard=True, freshness_policy=self.policy, obs_png_quality=80,
            read_authorization=read, separate_phone_warmup=True,retry_expired_read=True)
        owner = TvAsyncOwner(finalize=session.close)
        try:
            with owner:
                owner.call(session.open)
                scene = owner.call(session.observe, after=self.clock())
                good = (((scene.native.page, scene.native.focus) in {
                    ("applications_list", "aha"), ("myjio_home", "home")}
                    or worker._tv_standby.store(worker).editor_ready(scene))
                    and session.last_phone_controls.view.page == "remote")
                guard()
        finally:
            if not session.drained or not owner.owns_drain(owner.drain_receipt):
                worker._tv_native_undrained = session
                raise TvOrderLaneError("tv_native_drain_unproved")
        guard()
        if worker._number_switch_block_reason(token) is not None:
            raise TvOrderLaneError("device_busy")
        return good
