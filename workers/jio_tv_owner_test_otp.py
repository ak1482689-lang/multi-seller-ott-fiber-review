"""Local OWNER-ENTERED OTP for one existing private controlled test only.

No UI/network/storage action at import. Never a Telegram/customer handler,
mail reader, OTP requester or verification claim. Plaintext is accepted only
in memory, encrypted before the exact private-case CAS and never returned.
"""
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime,timezone
import math
import re
import threading
import time

from workers.jio_tv_input_journal import TvActionScope,TvInputJournal
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_request_handoff import _snapshot
from workers.jio_tv_receipt_freshness import REQUEST_FRESHNESS, policy_matches, policy_snapshot

_PROMPT_OUTCOMES=frozenset({'not_opened','waiting','accepted','cancelled','expired',
    'scope_lost','acceptance_held','unavailable'})


class TvOwnerTestOtpError(RuntimeError):
    def __init__(self):super().__init__('tv_owner_test_OTP_held_no_retry')


def _utc(value):
    if not isinstance(value,datetime):raise TvOwnerTestOtpError()
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


@dataclass(frozen=True)
class TvOwnerTestOtpReceipt:
    state:str='queued_for_private_verification_not_provider_success'


class TvOwnerTestOtp:
    """One exact original accepted-request challenge, never an old-code reset."""
    def __init__(self,journal,request_scope,*,encrypt,guard,clock=lambda:datetime.now(timezone.utc)):
        try:
            from workers.jio_tv_private_dispatch import PRIVATE_JOBS,PRIVATE_INTENTS
            if(not isinstance(journal,TvInputJournal)or type(request_scope)is not TvActionScope
                    or request_scope.phase!='request'or journal._jobs.name!=PRIVATE_JOBS
                    or journal._intents.name!=PRIVATE_INTENTS
                    or journal._jobs.database!=journal._leases.database
                    or not all(callable(value)for value in(encrypt,guard,clock))):raise ValueError
            self._journal,self._scope=journal,request_scope
            self._encrypt,self._guard,self._clock=encrypt,guard,clock
            self._lock=threading.Lock();self._used=False
            self._prompt_outcome='not_opened'
            counter=dict(request_scope._bindings)['otp_expiry_requeues']
            if type(counter)is not int or counter not in(0,1):raise ValueError
            self._request_action='resend_otp'if counter else'generate_otp'
            self._reference=journal.request_reference(request_scope,action=self._request_action)
            if type(self._reference)is not TvOtpRequestRef:raise ValueError
            self._row=deepcopy(self._read())
        except Exception:raise TvOwnerTestOtpError()from None

    def _read(self):
        if self._guard()is not True:raise TvOwnerTestOtpError()
        values=dict(self._scope._bindings)
        row=self._journal._jobs.find_one({'_id':values['_id']})
        now=_utc(self._clock())
        if(type(row)is not dict or row.get('state')!='awaiting_customer_otp'
                or row.get('number_backend')!='tv'or row.get('tv_private_case_id')!=row['_id']
                or row.get('otp_request_confirmed')is not True
                or type(row.get('otp_generation'))is not int
                or row['otp_generation']!=self._reference.otp_generation+1
                or('tv_otp_request_ref'in row and TvOtpRequestRef.from_metadata(row['tv_otp_request_ref'])!=self._reference)
                or row.get('tv_otp_request_intent_id')!=self._reference.intent_id
                or row.get('tv_otp_request_qualification_id')!=values['tv_qualification_id']
                or any(row.get(name)!=values[name]for name in(
                    '_id','assigned_device_id','mobile_ciphertext','tv_qualification_id'))
                or 'customer_cancelled_at'in row or row.get('customer_cancel_refund_pending')is True
                or type(row.get('otp_expiry_requeues',0))is not int
                or row.get('otp_expiry_requeues',0)!=values['otp_expiry_requeues']
                or any(row.get(key)is not None for key in('otp_received_at','otp_ciphertext'))
                or min(_utc(row.get('otp_expires_at')),_utc(row.get('customer_action_deadline_at')))<=now):
            raise TvOwnerTestOtpError()
        evidence = self._journal.otp_request_evidence(self._scope,action=self._request_action)
        if (evidence is None or evidence._intent_id != self._reference.intent_id
                or not policy_matches(row, evidence._freshness_policy,
                    qualification_id=evidence._qualification_id, field=REQUEST_FRESHNESS)
                or self._journal.request_reference(self._scope,action=self._request_action)!=self._reference
                or self._guard()is not True):
            raise TvOwnerTestOtpError()
        if any(row.get(key)is not None for key in('otp_accepted_at','customer_actions_closed_at')):
            # A known negative Submit may retain the OLD challenge's closure
            # metadata. Do not erase it to make a new code look eligible.
            # Only an accepted, consented Resend with its fully validated
            # original Submit history can explain those historical fields.
            from workers.jio_tv_resend_handoff import require_resend_submit_history
            if self._request_action!='resend_otp':raise TvOwnerTestOtpError()
            snapshot=self._journal._provider_snapshot(self._scope,'resend_otp')
            consent=row.get('tv_resend_authorization')
            if snapshot is None or type(consent)is not dict:raise TvOwnerTestOtpError()
            requested=_utc(consent.get('requested_at'))
            if not requested<=evidence.observed_at:raise TvOwnerTestOtpError()
            require_resend_submit_history(self._journal,self._scope,parent_request=snapshot[1],
                outcome_marker=row.get('tv_otp_outcome'),requested_at=requested)
            for key in('otp_accepted_at','customer_actions_closed_at'):
                if row.get(key)is not None and not _utc(row[key])<=requested:
                    raise TvOwnerTestOtpError()
            if row.get('customer_actions_closed_reason')not in(None,'otp_accepted'):
                raise TvOwnerTestOtpError()
        finished=_utc(self._clock())
        if finished<now or min(_utc(row['otp_expires_at']),_utc(row['customer_action_deadline_at']))<=finished:
            raise TvOwnerTestOtpError()
        return row

    @property
    def deadline(self):return min(_utc(self._row['otp_expires_at']),_utc(self._row['customer_action_deadline_at']))

    @property
    def prompt_outcome(self):
        """Finite local-form state only; never a code, error text or success proof."""
        value=self._prompt_outcome
        return value if type(value)is str and value in _PROMPT_OUTCOMES else'unavailable'

    def accept(self,code):
        if not self._lock.acquire(blocking=False):raise TvOwnerTestOtpError()
        try:
            if self._used:raise ValueError
            self._used=True
            if type(code)is not str or re.fullmatch('[0-9]{6}',code)is None:raise ValueError
            current=self._read()
            names=('_id','state','number_backend','tv_private_case_id','assigned_device_id','mobile_ciphertext',
                'tv_qualification_id','otp_generation','otp_expiry_requeues','otp_request_confirmed',
                'tv_otp_request_intent_id','tv_otp_request_qualification_id','tv_otp_requested_at','tv_otp_request_recorded_at',
                'tv_otp_request_ref','tv_otp_request_freshness','tv_private_dispatch','otp_expires_at','customer_action_deadline_at',
                'otp_received_at','otp_accepted_at','customer_actions_closed_at','otp_ciphertext','failure_code')
            if any(_snapshot(current,key)!=_snapshot(self._row,key)for key in names):raise ValueError
            cipher=self._encrypt(code);code=None
            if type(cipher)is not str or not 16<=len(cipher)<=8192:raise ValueError
            before=_utc(self._clock())
            if before>=self.deadline or self._guard()is not True:raise ValueError
            now=_utc(self._clock())
            if now<before or now>=self.deadline:raise ValueError
            query={key:_snapshot(self._row,key)for key in names}
            query.update(policy_snapshot(self._row, qualification_id=self._row['tv_qualification_id']))
            query.update(customer_cancelled_at={'$exists':False},customer_cancel_refund_pending={'$ne':True})
            query['$and']=[{'otp_expires_at':{'$gt':now}},{'customer_action_deadline_at':{'$gt':now}}]
            result=self._journal._jobs.update_one(query,{'$set':{'state':'ready_verify_otp',
                'otp_ciphertext':cipher,'otp_received_at':now,'otp_accepted_at':now,
                'customer_actions_closed_at':now,'customer_actions_closed_reason':'otp_accepted',
                'lease_until':None,'updated_at':now},'$push':{'audit':{'state':'ready_verify_otp',
                    'note':'Owner entered encrypted OTP in private controlled test.','at':now}}})
            if result.acknowledged is not True or result.matched_count!=1:raise ValueError
            return TvOwnerTestOtpReceipt()
        except Exception:raise TvOwnerTestOtpError()from None
        finally:self._lock.release()


def prompt_owner_test_otp(adapter,*,maximum_seconds=60):
    """Owner operates the masked local form; no automated auth-dialog input."""
    if (type(adapter)is not TvOwnerTestOtp or type(maximum_seconds)is not int or not 1<=maximum_seconds<=90
            or threading.current_thread()is not threading.main_thread()):
        raise TvOwnerTestOtpError()
    import tkinter as tk
    from tkinter import ttk
    result=[];root=None;code=status=countdown=field=submit_button=None
    try:
        root=tk.Tk();root.title('Jio - Private Controlled Test OTP');root.geometry('600x330')
        adapter._prompt_outcome='waiting'
        root.attributes('-topmost',True)
        code=tk.StringVar();status=tk.StringVar(value='Enter the NEW six-digit SMS code here, then press Enter or Use OTP once. Not in chat.')
        countdown=tk.StringVar()
        ttk.Label(root,text='Controlled MyJio test - owner OTP',font=('Segoe UI',14)).pack(pady=14)
        ttk.Label(root,textvariable=status,wraplength=520).pack(pady=8)
        ttk.Label(root,textvariable=countdown,wraplength=520).pack(pady=4)
        field=ttk.Entry(root,textvariable=code,show='*',font=('Segoe UI',18),width=12);field.pack(pady=8)
        stop=time.monotonic()+maximum_seconds
        closed=busy=False
        def close(outcome='cancelled'):
            nonlocal closed
            if closed:return
            closed=True
            adapter._prompt_outcome=outcome;code.set('');root.destroy()
        def seconds_left():
            return min(stop-time.monotonic(),(adapter.deadline-_utc(adapter._clock())).total_seconds())
        def submit(event=None):
            nonlocal busy
            if closed or busy:return 'break'
            if seconds_left()<=0:
                close('expired');return 'break'
            if re.fullmatch('[0-9]{6}',code.get())is None:
                status.set('Enter exactly six digits, then press Enter or Use OTP once. No code was submitted.')
                field.focus_set();return 'break'
            busy=True
            submit_button.state(['disabled'])
            outcome='acceptance_held'
            try:result.append(adapter.accept(code.get()));outcome='accepted'
            except TvOwnerTestOtpError:result.clear()
            except Exception:result.clear();outcome='unavailable'
            finally:close(outcome)
            return 'break'
        submit_button=ttk.Button(root,text='Use OTP once for this private test',command=submit)
        submit_button.pack(pady=8)
        ttk.Button(root,text='Cancel test input',command=close).pack()
        root.protocol('WM_DELETE_WINDOW',close)
        root.bind('<Return>',submit);root.bind('<KP_Enter>',submit)
        root.bind('<Escape>',lambda event:close())
        def tick():
            if closed or busy:return
            if seconds_left()<=0:
                close('expired');return
            try:adapter._read()
            except Exception:close('scope_lost');return
            remaining=seconds_left()
            if remaining<=0:
                close('expired');return
            countdown.set(f'{math.ceil(remaining)} seconds remaining. No automatic resend.')
            root.after(500,tick)
        root.update_idletasks();root.deiconify();root.lift();field.focus_set()
        tick()
        if not closed:root.mainloop()
        return result[0]if result else None
    except Exception:
        adapter._prompt_outcome='unavailable'
        raise TvOwnerTestOtpError()from None
    finally:
        if code is not None:
            try:code.set('')
            except tk.TclError:pass
        if root is not None:
            try:root.destroy()
            except tk.TclError:pass
        # Tk variables and callback closures may form Python cycles after the
        # window is destroyed. A later native-reader thread can collect them,
        # invoking Tcl finalizers on the wrong thread and aborting the whole
        # worker process. Retire variables HERE on the GUI-owning main thread,
        # detach their interpreter refs, then empty the shared closure cells.
        try:_retire_owner_form_variables((code,status,countdown))
        finally:code=status=countdown=field=submit_button=root=None


def _retire_owner_form_variables(variables):
    """No UI/input/storage; deterministic main-thread Tcl reference teardown."""
    if threading.current_thread()is not threading.main_thread():
        raise TvOwnerTestOtpError()
    failed=False
    for variable in variables:
        if variable is None or getattr(variable,'_tk',None)is None:continue
        try:
            type(variable).__del__(variable)
        except Exception:failed=True
        finally:
            # tkinter.Variable.__del__ deliberately no-ops after _tk=None.
            # Any late collection on a native thread now has no Tcl work.
            variable._tk=None
            variable._root=None
    if failed:raise TvOwnerTestOtpError()from None
