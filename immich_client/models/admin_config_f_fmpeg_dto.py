from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.audio_codec import AudioCodec
from ..models.cq_mode import CQMode
from ..models.tone_mapping import ToneMapping
from ..models.transcode_hw_accel import TranscodeHWAccel
from ..models.transcode_policy import TranscodePolicy
from ..models.video_codec import VideoCodec
from ..models.video_container import VideoContainer

if TYPE_CHECKING:
    from ..models.admin_config_f_fmpeg_realtime_dto import AdminConfigFFmpegRealtimeDto


T = TypeVar("T", bound="AdminConfigFFmpegDto")


@_attrs_define
class AdminConfigFFmpegDto:
    """
    Attributes:
        accel (TranscodeHWAccel): Transcode hardware acceleration
        accel_decode (bool): Accelerated decode
        accepted_audio_codecs (list[AudioCodec]): Accepted audio codecs
        accepted_containers (list[VideoContainer]): Accepted containers
        accepted_video_codecs (list[VideoCodec]): Accepted video codecs
        bframes (int): B-frames
        cq_mode (CQMode): CQ mode
        crf (int): CRF
        gop_size (int): GOP size
        max_bitrate (str): Max bitrate
        preferred_hw_device (str): Preferred hardware device
        preset (str): Preset
        realtime (AdminConfigFFmpegRealtimeDto):
        refs (int): References
        target_audio_codec (AudioCodec): Target audio codec
        target_resolution (str): Target resolution
        target_video_codec (VideoCodec): Target video codec
        temporal_aq (bool): Temporal AQ
        threads (int): Threads
        tonemap (ToneMapping): Tone mapping
        transcode (TranscodePolicy): Transcode policy
        two_pass (bool): Two pass
    """

    accel: TranscodeHWAccel
    accel_decode: bool
    accepted_audio_codecs: list[AudioCodec]
    accepted_containers: list[VideoContainer]
    accepted_video_codecs: list[VideoCodec]
    bframes: int
    cq_mode: CQMode
    crf: int
    gop_size: int
    max_bitrate: str
    preferred_hw_device: str
    preset: str
    realtime: AdminConfigFFmpegRealtimeDto
    refs: int
    target_audio_codec: AudioCodec
    target_resolution: str
    target_video_codec: VideoCodec
    temporal_aq: bool
    threads: int
    tonemap: ToneMapping
    transcode: TranscodePolicy
    two_pass: bool
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        accel = self.accel.value

        accel_decode = self.accel_decode

        accepted_audio_codecs = []
        for accepted_audio_codecs_item_data in self.accepted_audio_codecs:
            accepted_audio_codecs_item = accepted_audio_codecs_item_data.value
            accepted_audio_codecs.append(accepted_audio_codecs_item)

        accepted_containers = []
        for accepted_containers_item_data in self.accepted_containers:
            accepted_containers_item = accepted_containers_item_data.value
            accepted_containers.append(accepted_containers_item)

        accepted_video_codecs = []
        for accepted_video_codecs_item_data in self.accepted_video_codecs:
            accepted_video_codecs_item = accepted_video_codecs_item_data.value
            accepted_video_codecs.append(accepted_video_codecs_item)

        bframes = self.bframes

        cq_mode = self.cq_mode.value

        crf = self.crf

        gop_size = self.gop_size

        max_bitrate = self.max_bitrate

        preferred_hw_device = self.preferred_hw_device

        preset = self.preset

        realtime = self.realtime.to_dict()

        refs = self.refs

        target_audio_codec = self.target_audio_codec.value

        target_resolution = self.target_resolution

        target_video_codec = self.target_video_codec.value

        temporal_aq = self.temporal_aq

        threads = self.threads

        tonemap = self.tonemap.value

        transcode = self.transcode.value

        two_pass = self.two_pass

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "accel": accel,
                "accelDecode": accel_decode,
                "acceptedAudioCodecs": accepted_audio_codecs,
                "acceptedContainers": accepted_containers,
                "acceptedVideoCodecs": accepted_video_codecs,
                "bframes": bframes,
                "cqMode": cq_mode,
                "crf": crf,
                "gopSize": gop_size,
                "maxBitrate": max_bitrate,
                "preferredHwDevice": preferred_hw_device,
                "preset": preset,
                "realtime": realtime,
                "refs": refs,
                "targetAudioCodec": target_audio_codec,
                "targetResolution": target_resolution,
                "targetVideoCodec": target_video_codec,
                "temporalAQ": temporal_aq,
                "threads": threads,
                "tonemap": tonemap,
                "transcode": transcode,
                "twoPass": two_pass,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_f_fmpeg_realtime_dto import AdminConfigFFmpegRealtimeDto  # noqa: PLC0415

        d = dict(src_dict)
        accel = TranscodeHWAccel(d.pop("accel"))

        accel_decode = d.pop("accelDecode")

        accepted_audio_codecs = []
        _accepted_audio_codecs = d.pop("acceptedAudioCodecs")
        for accepted_audio_codecs_item_data in _accepted_audio_codecs:
            accepted_audio_codecs_item = AudioCodec(accepted_audio_codecs_item_data)

            accepted_audio_codecs.append(accepted_audio_codecs_item)

        accepted_containers = []
        _accepted_containers = d.pop("acceptedContainers")
        for accepted_containers_item_data in _accepted_containers:
            accepted_containers_item = VideoContainer(accepted_containers_item_data)

            accepted_containers.append(accepted_containers_item)

        accepted_video_codecs = []
        _accepted_video_codecs = d.pop("acceptedVideoCodecs")
        for accepted_video_codecs_item_data in _accepted_video_codecs:
            accepted_video_codecs_item = VideoCodec(accepted_video_codecs_item_data)

            accepted_video_codecs.append(accepted_video_codecs_item)

        bframes = d.pop("bframes")

        cq_mode = CQMode(d.pop("cqMode"))

        crf = d.pop("crf")

        gop_size = d.pop("gopSize")

        max_bitrate = d.pop("maxBitrate")

        preferred_hw_device = d.pop("preferredHwDevice")

        preset = d.pop("preset")

        realtime = AdminConfigFFmpegRealtimeDto.from_dict(d.pop("realtime"))

        refs = d.pop("refs")

        target_audio_codec = AudioCodec(d.pop("targetAudioCodec"))

        target_resolution = d.pop("targetResolution")

        target_video_codec = VideoCodec(d.pop("targetVideoCodec"))

        temporal_aq = d.pop("temporalAQ")

        threads = d.pop("threads")

        tonemap = ToneMapping(d.pop("tonemap"))

        transcode = TranscodePolicy(d.pop("transcode"))

        two_pass = d.pop("twoPass")

        admin_config_f_fmpeg_dto = cls(
            accel=accel,
            accel_decode=accel_decode,
            accepted_audio_codecs=accepted_audio_codecs,
            accepted_containers=accepted_containers,
            accepted_video_codecs=accepted_video_codecs,
            bframes=bframes,
            cq_mode=cq_mode,
            crf=crf,
            gop_size=gop_size,
            max_bitrate=max_bitrate,
            preferred_hw_device=preferred_hw_device,
            preset=preset,
            realtime=realtime,
            refs=refs,
            target_audio_codec=target_audio_codec,
            target_resolution=target_resolution,
            target_video_codec=target_video_codec,
            temporal_aq=temporal_aq,
            threads=threads,
            tonemap=tonemap,
            transcode=transcode,
            two_pass=two_pass,
        )

        admin_config_f_fmpeg_dto.additional_properties = d
        return admin_config_f_fmpeg_dto

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
