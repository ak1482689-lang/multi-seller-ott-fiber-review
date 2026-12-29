"""Finite READ-ONLY native batches for the narrow PHONE-gallery return.

This is not the seven-child passive snapshot format or a TV input factory.
Record order is device-side framing, not fabricated per-command host times.
The caller retains ORIGINAL whole-bracket times, fresh exclusive ownership,
unmodified two-second freshness and an independent final dispatch fence.
"""
import re
import struct
from uuid import UUID
from io import BytesIO

from workers.jio_tv_phone_state import parse_window_policy
from workers.jio_tv_ime_window import parse_ime_window
from workers.jio_tv_passive_phone import _exact_foreground
from workers.jio_tv_phone_return import PhoneReturnError

READS={
 'before':(('boot_before',('cat','/proc/sys/kernel/random/boot_id')),
  ('policy_before',('dumpsys','window','policy')),
  ('foreground_before',('dumpsys','window','displays')),
  ('ime_window',('dumpsys','window','windows'))),
 'after':(('foreground_after',('dumpsys','window','displays')),
  ('policy_after',('dumpsys','window','policy')),
  ('boot_after',('cat','/proc/sys/kernel/random/boot_id'))),
}

# WindowManager includes background window descriptions too. A complete
# observed dump can exceed64KiB without changing the IME schema. Admit up to
#128KiB for THIS record only, inside the unchanged256KiB aggregate envelope.
WINDOW_FACT_LIMIT=131072


def native_fact_limit(name):
 return WINDOW_FACT_LIMIT if name=='ime_window' else 65536


def _scope(role,nonce):
 if role not in READS or type(nonce) is not str or re.fullmatch('[0-9a-f]{32}',nonce) is None:
  raise PhoneReturnError('phone_batch_config_invalid')


def _tag(nonce,name):return b'JIO-PHONE-1:'+nonce.encode('ascii')+b':'+name.encode('ascii')


def native_batch_tail(role,nonce):
 """Only fixed cat/dumpsys, nonce printf and finite Android read timeouts."""
 _scope(role,nonce);steps=['set -e']
 for name,command in READS[role]:
  steps.append("printf '\\000"+_tag(nonce,name).decode('ascii')+"\\000'")
  steps.append('toybox timeout -s KILL 1 '+' '.join(command))
 steps.append("printf '\\000"+_tag(nonce,'end').decode('ascii')+"\\000'")
 # ADB exec-out itself escape_arg()s EACH argument after its executable.
 # Pass one script argv unchanged; prequoting here double-quotes its body.
 # Neither identity values nor caller-supplied commands enter that body.
 return ('exec-out','toybox','timeout','-s','KILL','2','sh','-c','; '.join(steps))


class NativeBatchBytes:
 def __init__(self,role,nonce):
  _scope(role,nonce);self._role=role;self._nonce=nonce;self._data=bytearray()
 def feed(self,chunk):
  if type(chunk) is not bytes or len(self._data)+len(chunk)>262144+2048:
   raise PhoneReturnError('phone_batch_output_unqualified')
  self._data.extend(chunk)
 def finish(self):
  parts=bytes(self._data).split(b'\0');reads=READS[self._role]
  if len(parts)!=len(reads)*2+3 or parts[0]!=b'' or parts[-1]!=b'' or parts[-2]!=_tag(self._nonce,'end'):
   raise PhoneReturnError('phone_batch_output_unqualified')
  result=[]
  for index,(name,_) in enumerate(reads):
   tag,raw=parts[index*2+1:index*2+3]
   if tag!=_tag(self._nonce,name) or not 1<=len(raw)<=native_fact_limit(name):
    raise PhoneReturnError('phone_batch_output_unqualified')
   result.append((name,raw))
  return tuple(result)


def validate_native_bracket(before,after,boot):
 """Native facts only. Does NOT establish timing, source or input authority."""
 try:
  if type(boot) is not str or str(UUID(boot))!=boot:raise ValueError
  rows=before+after
  names=tuple(name for role in ('before','after') for name,_ in READS[role])
  if (type(before) is not tuple or type(after) is not tuple
   or tuple(name for name,raw in rows)!=names
   or any(type(raw) is not bytes or not 1<=len(raw)<=native_fact_limit(name) for name,raw in rows)
   or sum(len(raw) for name,raw in rows)>262144):raise ValueError
  values=dict(rows)
  if any(values[k].decode('ascii').strip().lower()!=boot for k in ('boot_before','boot_after')):raise ValueError
  for k in ('foreground_before','foreground_after'):_exact_foreground(values[k])
  p,q=(parse_window_policy(values[k]) for k in ('policy_before','policy_after'))
  if p!=q or p.screen_on is not True or p.keyguard_clear is not True:raise ValueError
  ime=parse_ime_window(values['ime_window'],max_bytes=WINDOW_FACT_LIMIT)
  if ime.visibility!='hidden':raise ValueError
  return 'phone_gallery_native_facts_only_not_input_proof'
 except Exception:
  raise PhoneReturnError('phone_batch_state_unqualified') from None


class RawPhoneImageBytes:
 """Exact observed 16-byte sRGB/RGBA header + opaque720x1600 raw pixels.

 AOSP screencap writes width,height,format,colorspace then unpadded rows.
 Only the physically measured format(720,1600,1,1) is accepted here. Unknown,
 truncated, rotated, HDR, transparent or overlong output is held, not guessed.
 """
 def __init__(self):self._data=bytearray()
 def feed(self,chunk):
  if type(chunk) is not bytes or len(self._data)+len(chunk)>4608016:
   raise PhoneReturnError('phone_raw_image_unqualified')
  self._data.extend(chunk)
 def finish(self):
  from PIL import Image
  raw=bytes(self._data)
  if len(raw)!=4608016 or struct.unpack('<IIII',raw[:16])!=(720,1600,1,1):
   raise PhoneReturnError('phone_raw_image_unqualified')
  with Image.frombytes('RGBA',(720,1600),raw[16:]) as picture:
   with picture.getchannel('A') as alpha:
    if alpha.getextrema()!=(255,255):raise PhoneReturnError('phone_raw_image_unqualified')
   with picture.convert('RGB') as image,BytesIO() as output:
    image.save(output,'PNG');return output.getvalue()


def phone_header_tail():
 """Explicit finite top181-row transport, NOT an unexpected truncated frame."""
 return ('exec-out','toybox','timeout','-s','KILL','2','sh','-c','screencap | head -c 521296')


class RawPhoneHeaderBytes:
 """Exactly16-byte original frame header +181 full-width RGBA rows.

 The returned PNG is honestly720x181. It cannot satisfy the full-phone or TV
 parser. Omitted lower phone pixels are never synthesized into a screenshot.
 """
 def __init__(self):self._data=bytearray()
 def feed(self,chunk):
  if type(chunk) is not bytes or len(self._data)+len(chunk)>521296:
   raise PhoneReturnError('phone_raw_header_unqualified')
  self._data.extend(chunk)
 def finish(self):
  from PIL import Image
  raw=bytes(self._data)
  if len(raw)!=521296 or struct.unpack('<IIII',raw[:16])!=(720,1600,1,1):
   raise PhoneReturnError('phone_raw_header_unqualified')
  with Image.frombytes('RGBA',(720,181),raw[16:]) as picture:
   with picture.getchannel('A') as alpha:
    if alpha.getextrema()!=(255,255):raise PhoneReturnError('phone_raw_header_unqualified')
   with picture.convert('RGB') as image,BytesIO() as output:
    image.save(output,'PNG');return output.getvalue()
