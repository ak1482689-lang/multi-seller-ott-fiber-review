"""Private editor qualification -> observed Apps/Aha, before any number input.

This is NOT recovery of a partially typed number or an uncertain native call.
The original Open Editor ACK and absence of ALL clear/type/OTP intents are
mandatory. A lost Back ACK, unknown/frozen screen or changed number holds; no
extra Back, original-key replay, financial write or lease release is provided.
"""
from dataclasses import dataclass,field
import threading

from utils.jio_customer_controls import IRREVERSIBLE_FIELDS

from workers.jio_tv_input_journal import TvActionScope,TvInputJournal
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_request_flow import TvRequestPorts,TvRequestPreparationReceipt


class TvPreparationReturnError(RuntimeError):
    def __init__(self):self.code='tv_private_preparation_return_held';super().__init__(self.code)


@dataclass(frozen=True)
class TvPreparationReturnReceipt:
    prepared:TvRequestPreparationReceipt=field(repr=False)
    scene:object=field(repr=False)
    state:str='private_preparation_returned_without_number_or_OTP_input'


class TvPreparationReturn:
    def __init__(self,journal,*,ports):
        if not isinstance(journal,TvInputJournal)or type(ports)is not TvRequestPorts:
            raise TvPreparationReturnError()
        from workers.jio_tv_private_dispatch import PRIVATE_JOBS,PRIVATE_INTENTS
        if(journal._jobs.name!=PRIVATE_JOBS or journal._intents.name!=PRIVATE_INTENTS
                or journal._jobs.database!=journal._leases.database):raise TvPreparationReturnError()
        self._journal,self._ports=journal,ports;self._scope=None;self._used=False
        self._lock=threading.Lock()

    def _guard(self):
        self._journal.require_owned(self._scope)
        decision=self._ports.guard()
        if decision is not None and decision is not True:raise TvPreparationReturnError()
        values=dict(self._scope._bindings)
        current=self._journal._jobs.find_one({'_id':values['_id']})
        if(current is None or TvActionScope.from_job(current)!=self._scope
                or current.get('otp_request_confirmed')is not None and current.get('otp_request_confirmed')is not False
                or any(current.get(key)is not None for key in('tv_otp_request_ref','tv_apps_checkpoint',
                    'otp_received_at','otp_submit_started_at','myjio_verified_at',*IRREVERSIBLE_FIELDS))):raise TvPreparationReturnError()
        if self._journal._intents.find_one({'job_id':values['_id'],'action':{'$in':[
                'clear_mobile','enter_mobile','generate_otp','resend_otp','submit_otp']}},{'_id':1})is not None:
            raise TvPreparationReturnError()
        return True

    def restore(self,scope,prepared):
        if not self._lock.acquire(blocking=False):raise TvPreparationReturnError()
        try:
            if self._used or type(prepared)is not TvRequestPreparationReceipt:raise TvPreparationReturnError()
            self._used=True;self._scope=scope;self._guard()
            original=prepared.scene.editor.entry_digits
            if not isinstance(original,str)or len(original)!=10 or not original.isascii()or not original.isdigit():
                raise TvPreparationReturnError()
            if self._journal.receipt(scope,'open_number_editor').state!='transport_acked':raise TvPreparationReturnError()
            ports=self._ports
            def observe(*,after):
                if ports.prepare_scene_observation is not None:
                    if ports.prepare_scene_observation()is not True:raise TvPreparationReturnError()
                scene=ports.observe_scene(after=after)
                if ports.phone_from_scene is not None:ports.phone_from_scene(scene)
                return scene
            cursor=TvNumberNavigator(observe=observe,remote=ports.remote,
                wait_for_transition=ports.wait_for_navigation_transition,
                guard=self._guard,source_session=ports.source_session,
                source_uuid=ports.source_uuid,phone_session=ports.phone_session,context=ports.context,
                clock=ports.clock,freshness_policy=ports.freshness_policy,
                refresh_dispatch=ports.prepare_scene_observation is not None)
            final=None
            def leave():
                nonlocal final
                value=cursor._read(ports.clock())
                if(value.native!=TvLocation()or value.editor.page!='number'
                        or value.editor.focus!='keypad:0'or value.editor.entry_digits!=original
                        or value.editor.tv_keyboard is not False):raise TvPreparationReturnError()
                previous='number';seen=set()
                for _ in range(4):
                    value=cursor._step(value,'BACK')
                    if value.editor not in {TvReadout(),TvReadout(tv_keyboard=False)}:raise TvPreparationReturnError()
                    native=value.native;point=(native.page,native.focus)
                    if point in seen:raise TvPreparationReturnError()
                    seen.add(point)
                    if point==('applications_list','aha')and native.aha_ready is True:
                        final=value;return True
                    if native.page=='myjio_profile':
                        if previous!='number'or native.focus!='registered_mobile'or native.registered_mobile!=original:
                            raise TvPreparationReturnError()
                    elif native.page=='myjio_settings':
                        if native.focus not in {'profile','settings'}or previous=='myjio_home':raise TvPreparationReturnError()
                    elif point!=('myjio_home','home'):raise TvPreparationReturnError()
                    previous=native.page
                raise TvPreparationReturnError()
            self._journal.perform(scope,'return_prepared_apps',leave)
            self._guard()
            return TvPreparationReturnReceipt(prepared,final)
        except BaseException as error:
            if not isinstance(error,Exception):raise
            raise TvPreparationReturnError()from None
        finally:self._lock.release()
