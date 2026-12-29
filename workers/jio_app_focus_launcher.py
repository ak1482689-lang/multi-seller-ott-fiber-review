"""Explicit owner-admitted launcher; ordinary worker main remains OFF.

This module never converts a saved DRAFT into approval, creates admission,
reads chat credentials, changes a worker task or starts a second worker. Only
the operator may invoke it after separate idle/release/physical acceptance.
Encrypted admission must be outside this checkout and purpose-bound to the
current Windows user; no plaintext manifest, OBS password or customer row is
written or logged. Revoking/changing the exact file holds subsequent guards.
"""
import argparse
import ctypes
from ctypes import wintypes
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys

if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from workers.jio_app_focus import AppFocusError
from workers.jio_app_focus_broker_client import FocusBrokerBinding, validate_binding_paths
from workers.jio_app_focus_runtime import FocusPhysicalBinding, FocusJobRuntimeFactory

_ENTROPY = b'Sony focused-row admitted runtime / v1'
_MAX_FILE = 65536
_SOURCE = frozenset({'workers/jio_stb_worker.py', 'workers/jio_obs_order_reset.py', 'workers/jio_app_focus_runtime.py',
                     'workers/jio_app_focus_launcher.py'})
_STANDING_SOURCE = _SOURCE | frozenset({'workers/__init__.py', 'workers/jio_app_focus.py',
    'workers/jio_app_focus_decode.py', 'workers/jio_app_focus_obs.py',
    'workers/jio_app_focus_broker.py', 'workers/jio_app_focus_broker_client.py'})


def _pairs(values):
    result={}
    for key,value in values:
        if key in result:raise AppFocusError()
        result[key]=value
    return result


def _read_cipher(path):
    path=Path(path)
    if not path.is_absolute() or not path.is_file():raise AppFocusError()
    for candidate in (path,*path.parents):
        info=candidate.lstat()
        if candidate.is_symlink() or getattr(info,'st_file_attributes',0)&0x400:
            raise AppFocusError()
    with path.open('rb') as source:data=source.read(_MAX_FILE+1)
    if not 1<=len(data)<=_MAX_FILE:raise AppFocusError()
    return data


def _unprotect_current_user(ciphertext):
    if os.name!='nt':raise AppFocusError()
    class Blob(ctypes.Structure):
        _fields_=[('size',wintypes.DWORD),('data',ctypes.POINTER(ctypes.c_ubyte))]
    source_buffer=(ctypes.c_ubyte*len(ciphertext)).from_buffer_copy(ciphertext)
    entropy_buffer=(ctypes.c_ubyte*len(_ENTROPY)).from_buffer_copy(_ENTROPY)
    source=Blob(len(ciphertext),source_buffer)
    entropy=Blob(len(_ENTROPY),entropy_buffer)
    plain=Blob()
    crypt=ctypes.WinDLL('crypt32',use_last_error=True).CryptUnprotectData
    crypt.argtypes=[ctypes.POINTER(Blob),ctypes.c_void_p,ctypes.POINTER(Blob),
                   ctypes.c_void_p,ctypes.c_void_p,wintypes.DWORD,ctypes.POINTER(Blob)]
    crypt.restype=wintypes.BOOL
    free=ctypes.WinDLL('kernel32',use_last_error=True).LocalFree
    free.argtypes=[ctypes.c_void_p];free.restype=ctypes.c_void_p
    try:
        if not crypt(ctypes.byref(source),None,ctypes.byref(entropy),None,None,1,ctypes.byref(plain)):
            raise AppFocusError()
        if not 1<=plain.size<=32768:raise AppFocusError()
        return ctypes.string_at(plain.data,plain.size)
    finally:
        if plain.data:
            ctypes.memset(plain.data,0,plain.size)
            free(plain.data)
        ctypes.memset(source_buffer,0,len(ciphertext))
        ctypes.memset(entropy_buffer,0,len(_ENTROPY))


def _utc(text):
    if type(text) is not str:raise AppFocusError()
    result=datetime.fromisoformat(text)
    if result.tzinfo is None or result.utcoffset() is None:raise AppFocusError()
    return result.astimezone(timezone.utc)


class _FileAuthority:
    def __init__(self,path,digest,binding,issued,expires,source_files,now):
        self._path,self._digest,self._binding=path,digest,binding
        self._issued,self._expires,self._source_files,self._now=issued,expires,source_files,now

    def __call__(self,binding):
        try:
            moment=self._now()
            if (type(binding) is not FocusPhysicalBinding or binding!=self._binding
                    or not self._issued<=moment
                    or (self._expires is not None and not moment<self._expires)
                    or hashlib.sha256(_read_cipher(self._path)).hexdigest()!=self._digest):
                return False
            source_exact = all(hashlib.sha256(path.read_bytes()).hexdigest()==digest
                               for path,digest in self._source_files)
            # The finite admission may expire during encrypted/source file IO.
            # Pure expiry is checked AFTER those reads, not their old moment.
            final_now=self._now()
            return (source_exact and self._issued<=final_now
                    and (self._expires is None or final_now<self._expires))
        except Exception:return False


def load_admitted_factory(path,expected_cipher_sha256,*,decrypt=_unprotect_current_user,
                          now=lambda:datetime.now(timezone.utc),validate_paths=validate_binding_paths,
                          runtime_checkout=None):
    """No default file/discovery/fallback. Test ports never confer admission."""
    try:
        if (type(expected_cipher_sha256) is not str or len(expected_cipher_sha256)!=64
                or any(char not in '0123456789abcdef' for char in expected_cipher_sha256)
                or not callable(decrypt) or not callable(now) or not callable(validate_paths)):
            raise AppFocusError()
        path=Path(path)
        cipher=_read_cipher(path)
        if hashlib.sha256(cipher).hexdigest()!=expected_cipher_sha256:raise AppFocusError()
        raw=decrypt(cipher)
        if type(raw) is not bytes or not 1<=len(raw)<=32768:raise AppFocusError()
        manifest=json.loads(raw.decode('utf-8'),object_pairs_hook=_pairs)
        if (type(manifest) is not dict or set(manifest)!={'schema','state','owner_approved',
                'issued_at','expires_at','physical_binding','broker_binding','worker_source_sha256'}
                or type(manifest['schema']) is not int or manifest['schema'] not in {1,2}
                or manifest['owner_approved'] is not True):
            raise AppFocusError()
        standing=manifest['schema']==2
        if standing:
            # Explicit owner ON is standing configuration, not an expiring
            # maintenance window. Never infer this from schema1/expired drafts.
            if (manifest['state']!='owner_enabled_legacy_sony_focus'
                    or manifest['expires_at'] is not None):raise AppFocusError()
            issued,expires=_utc(manifest['issued_at']),None
            if not issued<=now():raise AppFocusError()
        else:
            if manifest['state']!='owner_admitted_legacy_sony_focus':raise AppFocusError()
            issued,expires=_utc(manifest['issued_at']),_utc(manifest['expires_at'])
            if not issued<=now()<expires:raise AppFocusError()
        physical=manifest['physical_binding'];broker=manifest['broker_binding']
        if type(physical) is not dict or set(physical)!=set(FocusPhysicalBinding.__dataclass_fields__):
            raise AppFocusError()
        if type(broker) is not dict or set(broker)!=set(FocusBrokerBinding.__dataclass_fields__):
            raise AppFocusError()
        physical=FocusPhysicalBinding(**physical)
        broker=dict(broker)
        if type(broker['source_sha256']) is not list:raise AppFocusError()
        broker['source_sha256']=tuple(tuple(pair) for pair in broker['source_sha256'])
        broker=FocusBrokerBinding(**broker)
        physical.require_valid();broker.require_valid()
        producer_root=Path(broker.candidate_checkout).resolve(strict=True)
        loaded_root=Path(__file__).resolve().parent.parent if runtime_checkout is None else Path(runtime_checkout).resolve(strict=True)
        if not standing and producer_root!=loaded_root:raise AppFocusError()
        root=loaded_root
        if path.resolve(strict=True).is_relative_to(root):raise AppFocusError()
        expected=manifest['worker_source_sha256']
        required=_STANDING_SOURCE if standing else _SOURCE
        if type(expected) is not dict or set(expected)!=required:raise AppFocusError()
        source_files=[]
        for relative,digest in expected.items():
            source=root/relative
            if (type(digest) is not str or len(digest)!=64
                    or any(char not in '0123456789abcdef' for char in digest)
                    or source.is_symlink() or not source.resolve(strict=True).is_relative_to(root)
                    or hashlib.sha256(source.read_bytes()).hexdigest()!=digest):
                raise AppFocusError()
            source_files.append((source,digest))
        validate_paths(broker)
        authority=_FileAuthority(path,expected_cipher_sha256,physical,issued,expires,tuple(source_files),now)
        if authority(physical) is not True:raise AppFocusError()
        return FocusJobRuntimeFactory(physical_binding=physical,broker_binding=broker,authority=authority,utc_now=now)
    except Exception:
        raise AppFocusError() from None


def main(argv=None):
    parser=argparse.ArgumentParser(description='Explicit owner-admitted Sony focused-screen worker launcher')
    parser.add_argument('--focus-binding-custody',required=True)
    parser.add_argument('--focus-binding-sha256',required=True)
    parser.add_argument('--tv-binding-custody')
    parser.add_argument('--tv-binding-sha256')
    args,remaining=parser.parse_known_args(argv)
    try:
        factory=load_admitted_factory(args.focus_binding_custody,args.focus_binding_sha256)
    except Exception:
        # Never echo private filenames, plaintext binding, errors or identifiers.
        print('Focused-screen admission held; no worker was started.',file=sys.stderr)
        return 2
    from workers.jio_stb_worker import main as worker_main
    if args.tv_binding_custody is not None or args.tv_binding_sha256 is not None:
        try:
            if not args.tv_binding_custody or not args.tv_binding_sha256:
                raise ValueError
            from workers.jio_tv_production import load_admitted_tv_setup
            setup=load_admitted_tv_setup(args.tv_binding_custody,args.tv_binding_sha256)
        except Exception:
            print('TV order admission held; no worker was started.',file=sys.stderr)
            return 2
        return worker_main(remaining,app_focus_runtime_factory=factory,tv_setup=setup)
    return worker_main(remaining,app_focus_runtime_factory=factory)


if __name__=='__main__':raise SystemExit(main())
