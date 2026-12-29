"""Shared exact prepared paired observation; no key/retry/age extension."""
from workers.jio_tv_phone import PhoneSample
from workers.jio_tv_scene import TvScene,PhoneVisualEvidence


class TvPairedInputObservationError(RuntimeError):
    def __init__(self):super().__init__('tv_prepared_pair_unconfirmed')


def observe_prepared_pair(ports,*,after):
    decision=ports.prepare_scene_observation()
    if decision is not True:
        from types import CoroutineType
        if type(decision)is CoroutineType:decision.close()
        raise TvPairedInputObservationError()
    scene=ports.observe_scene(after=after);sample=ports.phone_from_scene(scene)
    if type(scene)is not TvScene or type(sample)is not PhoneSample:raise TvPairedInputObservationError()
    image=scene.phone_visual if scene.phone_visual is not None else scene.phone
    if scene.phone_visual is not None:
        if(type(image)is not PhoneVisualEvidence or scene.phone.sequence!=image.sequence+1
                or sample.captured_at!=image.captured_at
                or not image.captured_at<=image.admitted_at<scene.phone.started_at):
            raise TvPairedInputObservationError()
    if(sample.source_session!=ports.phone_session or sample.context!=ports.context
            or image.source_session!=sample.source_session or image.context!=sample.context
            or sample.sequence!=image.sequence or sample.started_at!=image.started_at
            or sample.captured_at>scene.phone.captured_at):raise TvPairedInputObservationError()
    return scene
