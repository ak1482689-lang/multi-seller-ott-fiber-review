"""Opt-in two-sample read-only phone stream; never a production input factory.

Warm only the ADB transport, NOT the readiness data. Each nonce request starts
all seven original native reads AFTER its original host acquisition timestamp.
The stream exits after two samples, retains private raw bytes, and owns/drains
its child. Its first response uses explicit framing, not a fabricated EOF.
The trusted scene factory still qualifies schema, source, scope and device fence.
"""
import asyncio
import base64
import math
import re
import shlex
import subprocess
import time
import zlib
from uuid import uuid4

from workers.jio_tv_framed_phone import FramedPhoneSnapshot, NativeFactsBytes, _binding
from workers.jio_tv_phone_batch import READS, _scope, _tag, validate_native_bracket
from workers.jio_tv_scene import PhoneEvidence
from workers.jio_tv_observer import _await_owned


class TvWarmPhoneError(RuntimeError):
    def __init__(self, code='tv_warm_phone_unqualified'):
        self.code = code
        super().__init__(code)


def warm_pair_tail(nonces, *, compressed=False):
    if type(compressed) is not bool or type(nonces) is not tuple or len(nonces) != 2 or nonces[0] == nonces[1]:
        raise TvWarmPhoneError('tv_warm_phone_config_invalid')
    for nonce in nonces:
        _scope('before', nonce)
    greeting = 'JIO-PHONE-WARM-GZIP64-1' if compressed else 'JIO-PHONE-WARM-1'
    steps = ['set -e', "printf '"+greeting+"\\n'"]
    for nonce in nonces:
        steps.extend(('IFS= read -r request', '[ "$request" = "'+nonce+'" ]'))
        facts = []
        for role in ('before', 'after'):
            for name, command in READS[role]:
                facts.append("printf '\\000"+_tag(nonce, name).decode('ascii')+"\\000'")
                facts.append(' '.join(command))
        facts.append("printf '\\000"+_tag(nonce, 'end').decode('ascii')+"\\000'")
        # One STRICTER aggregate one-second native deadline replaces seven
        # per-command timers. All seven reads and their original order remain.
        # This avoids repeated timer-process overhead without extending time.
        bounded = 'toybox timeout -s KILL 1 sh -c '+shlex.quote('set -e; '+'; '.join(facts))
        if compressed:
            # Base64 prevents Windows stdout newline conversion from corrupting
            # binary gzip bytes. All original fields/framing remain INSIDE gzip.
            steps.append(bounded+' | toybox gzip -c | toybox base64')
            steps.append("printf '\\000"+_tag(nonce, 'wire_end').decode('ascii')+"\\000'")
        else:
            steps.append(bounded)
    # ADB exec-out is stdout-only. Raw shell-v2 provides stdin AND the remote
    # exit code; -T rejects devices without that protocol, no PTY/-x fallback.
    # adb shell joins argv without escaping, so send ONE explicitly quoted,
    # fixed command. No device/customer identity is interpolated in its body.
    # AOSP adb/client/commandline.cpp: adb_shell / RemoteShell / exec-out.
    command = 'toybox timeout -s KILL 8 sh -c '+shlex.quote('; '.join(steps))
    return ('shell', '-T', '-e', 'none', command)


def decode_compressed_facts(payload, nonce):
    """Exact bounded gzip/base64 envelope; no truncated/concatenated streams."""
    end = b'\0'+_tag(nonce, 'wire_end')+b'\0'
    if type(payload) is not bytes or not payload.endswith(end) or not 1 <= len(payload) <= 360000:
        raise TvWarmPhoneError()
    body = payload[:-len(end)]
    if re.fullmatch(rb'(?:[A-Za-z0-9+/=]{1,76}\r?\n)+', body) is None:
        raise TvWarmPhoneError()
    try:
        compressed = base64.b64decode(body.replace(b'\r\n', b'\n').replace(b'\n', b''), validate=True)
        if not 1 <= len(compressed) <= 270000:
            raise ValueError
        decoder = zlib.decompressobj(16+zlib.MAX_WBITS)
        raw = decoder.decompress(compressed, 262144+2049)
        if (not decoder.eof or decoder.unused_data or decoder.unconsumed_tail
                or not 1 <= len(raw) <= 262144+2048):
            raise ValueError
        return raw
    except Exception:
        raise TvWarmPhoneError() from None


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


class TvWarmPhonePair:
    """Exactly two fresh samples on one finite, pre-opened read-only child.

    sequence_start belongs to the trusted retained scene factory, not a buyer.
    Source/session, increasing sequence, schema and whole-pair freshness remain
    independently enforced by TvSceneObserver and the final input guard.
    """
    def __init__(self, *, adb_path, binding, authority, local_scope,
                 clock=time.perf_counter, process_factory=asyncio.create_subprocess_exec,
                 sequence_start=0, compressed=False):
        try:
            _binding(binding)
            if (type(adb_path) is not str or not adb_path or '\0' in adb_path
                    or any(not callable(port) for port in (authority, local_scope, clock, process_factory))
                    or type(sequence_start) is not int or not 0 <= sequence_start <= 10**12
                    or type(compressed) is not bool):
                raise ValueError
        except Exception:
            raise TvWarmPhoneError('tv_warm_phone_config_invalid') from None
        self._path, self._binding = adb_path, binding
        self._authority, self._local, self._clock, self._spawn = authority, local_scope, clock, process_factory
        self._sequence_start = sequence_start
        self._compressed = compressed
        self._nonces = uuid4().hex, uuid4().hex
        self._process = self._launch = None
        self._entered = self._held = self._busy = False
        self._drained = False
        self._idle = asyncio.Event()
        self._idle.set()
        self._index = 0
        self._last_clock = self._last_capture = -math.inf

    def _now(self):
        value = self._clock()
        if not _finite(value) or value < self._last_clock:
            raise ValueError
        self._last_clock = value
        return value

    async def _guard(self):
        if (self._held or self._local() is not True
                or await self._authority() is not True or self._held or self._local() is not True):
            raise ValueError

    def _recent(self, start):
        if self._held or self._local() is not True or not 0 <= self._now()-start <= 2:
            raise ValueError

    async def _drain(self):
        async def reap():
            process = self._process
            if process is None and self._launch is not None:
                try:
                    process = await self._launch
                except Exception:
                    return
            if process is not None:
                if process.stdin is not None:
                    try:
                        process.stdin.close()
                    except Exception:
                        pass  # Still kill/drain the already owned child.
                if process.returncode is None:
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass
                if process.stdout is not None:
                    while await process.stdout.read(4096):
                        pass
                await process.wait()
        try:
            await _await_owned(reap())
            self._drained = True
        except asyncio.CancelledError:
            raise asyncio.CancelledError() from None
        except Exception:
            raise TvWarmPhoneError() from None

    @property
    def drained(self):
        return self._drained is True and self._busy is False

    def _command_tail(self):
        return warm_pair_tail(self._nonces,compressed=self._compressed)

    def _expected_greeting(self):
        return b'JIO-PHONE-WARM-GZIP64-1'if self._compressed else b'JIO-PHONE-WARM-1'

    def _wire_limit(self):
        return 360000 if self._compressed else 262144+2048

    def _greeting_budget(self):
        return 3

    async def __aenter__(self):
        if self._entered or self._held:
            raise TvWarmPhoneError()
        self._entered = True
        self._busy = True
        self._idle.clear()
        phase = 'authority'
        try:
            async with asyncio.timeout(self._greeting_budget()):
                await self._guard()
                phase = 'spawn'
                self._launch = asyncio.create_task(self._spawn(
                    self._path, '-s', self._binding.phone_serial, *self._command_tail(),
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL, limit=self._wire_limit(),
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0)))
                self._process = await asyncio.shield(self._launch)
                # Windows ADB stdout can translate the one greeting newline.
                # Accept only these two exact greetings, not strip/fuzzy text.
                phase = 'greeting'
                greeting = await self._process.stdout.readuntil(b'\n')
                expected = self._expected_greeting()
                if greeting not in (expected+b'\n', expected+b'\r\n'):
                    raise ValueError
                phase = 'final_authority'
                await self._guard()
            return self
        except BaseException as error:
            self._held = True
            await self._drain()
            if isinstance(error, asyncio.CancelledError):
                raise asyncio.CancelledError() from None
            if not isinstance(error, Exception):
                raise
            code = ('tv_warm_phone_open_timeout' if isinstance(error, TimeoutError) else
                'tv_warm_phone_greeting_eof' if isinstance(error, asyncio.IncompleteReadError) else
                'tv_warm_phone_greeting_invalid' if phase == 'greeting' and isinstance(error, ValueError) else
                'tv_warm_phone_open_unowned' if phase in {'authority', 'final_authority'} else
                'tv_warm_phone_spawn_failed' if phase == 'spawn' else 'tv_warm_phone_open_failed')
            raise TvWarmPhoneError(code) from None
        finally:
            self._busy = False
            self._idle.set()

    async def __aexit__(self, *_):
        self._held = True
        async def close_when_idle():
            await self._idle.wait()
            await self._drain()
        await _await_owned(close_when_idle())

    async def capture(self):
        if not self._entered or self._held or self._index >= 2:
            raise TvWarmPhoneError()
        if self._busy:
            raise TvWarmPhoneError('tv_warm_phone_busy')
        self._busy = True
        self._idle.clear()
        try:
            start = self._now()
            if start <= self._last_capture:
                raise ValueError
            async with asyncio.timeout(2):
                await self._guard()
                self._recent(start)
                nonce = self._nonces[self._index]
                self._process.stdin.write(nonce.encode('ascii')+b'\n')
                await self._process.stdin.drain()
                end = 'wire_end' if self._compressed else 'end'
                payload = await self._process.stdout.readuntil(b'\0'+_tag(nonce, end)+b'\0')
                if self._compressed:
                    payload = decode_compressed_facts(payload, nonce)
                collector = NativeFactsBytes(nonce)
                collector.feed(payload)
                before, following = collector.finish()
                # The final sample additionally requires complete EOF and a
                # clean exit. First-sample framing is explicitly a new protocol.
                if self._index == 1:
                    self._process.stdin.close()
                    if await self._process.stdout.read(1) != b'' or await self._process.wait() != 0:
                        raise ValueError
                captured = self._now()
                self._recent(start)
                validate_native_bracket(before, following, self._binding.boot_id)
                await self._guard()
                self._recent(start)
                admitted = self._now()
                if not 0 <= admitted-start <= 2:
                    raise ValueError
            self._index += 1
            self._last_capture = captured
            return FramedPhoneSnapshot(self._binding, self._sequence_start+self._index,
                start, captured, admitted, before, following,
                'native-warm-gzip64-v1' if self._compressed else 'native-warm-framed-v1')
        except BaseException as error:
            self._held = True
            await self._drain()
            if isinstance(error, asyncio.CancelledError):
                raise asyncio.CancelledError() from None
            if not isinstance(error, Exception):
                raise
            raise TvWarmPhoneError() from None
        finally:
            self._busy = False
            self._idle.set()


class TvWarmPhonePairAdapter:
    """Distinct explicit bridge; the old seven-child/EOF schema is unchanged."""
    def __init__(self, *, reader, binding, schema_guard, clock=time.perf_counter):
        try:
            _binding(binding)
            if (type(reader) is not TvWarmPhonePair or reader._binding != binding
                    or reader._clock is not clock or not callable(schema_guard)):
                raise ValueError
        except Exception:
            raise TvWarmPhoneError('tv_warm_phone_config_invalid') from None
        self._reader, self._binding, self._schema, self._clock = reader, binding, schema_guard, clock
        self._last = reader._sequence_start
        self._held = self._busy = False

    async def read(self, *, after):
        if self._held or self._busy:
            raise TvWarmPhoneError()
        self._busy = True
        try:
            if not _finite(after) or self._schema() is not True:
                raise ValueError
            sample = await self._reader.capture()
            if self._schema() is not True:
                raise ValueError
            now = self._clock()
            if (type(sample) is not FramedPhoneSnapshot
                    or sample.binding != self._binding or sample.authority_model != (
                        'native-warm-gzip64-v1' if self._reader._compressed else 'native-warm-framed-v1')
                    or type(sample.sequence) is not int or sample.sequence <= self._last
                    or not all(_finite(value) for value in (sample.started_at, sample.captured_at, sample.admitted_at, now))
                    or not after < sample.started_at <= sample.captured_at <= sample.admitted_at <= now
                    or now-sample.started_at > 2):
                raise ValueError
            validate_native_bracket(sample.before, sample.following, self._binding.boot_id)
            self._last = sample.sequence
            return PhoneEvidence(self._binding.source_session, self._binding.context, sample.sequence,
                sample.started_at, sample.captured_at, True, True, False)
        except asyncio.CancelledError:
            self._held = True
            raise asyncio.CancelledError() from None
        except Exception:
            self._held = True
            raise TvWarmPhoneError() from None
        finally:
            self._busy = False
