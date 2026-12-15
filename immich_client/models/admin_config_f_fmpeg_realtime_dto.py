from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.hls_video_resolution import HlsVideoResolution
from ..models.video_codec import VideoCodec

T = TypeVar("T", bound="AdminConfigFFmpegRealtimeDto")


@_attrs_define
class AdminConfigFFmpegRealtimeDto:
    """
    Attributes:
        enabled (bool): Enable real-time HLS transcoding (alpha)
        resolutions (list[HlsVideoResolution]): Resolutions to use for real-time HLS transcoding
        video_codecs (list[VideoCodec]): Video codecs to use for real-time HLS transcoding
    """

    enabled: bool
    resolutions: list[HlsVideoResolution]
    video_codecs: list[VideoCodec]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        enabled = self.enabled

        resolutions = []
        for resolutions_item_data in self.resolutions:
            resolutions_item = resolutions_item_data.value
            resolutions.append(resolutions_item)

        video_codecs = []
        for video_codecs_item_data in self.video_codecs:
            video_codecs_item = video_codecs_item_data.value
            video_codecs.append(video_codecs_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "enabled": enabled,
                "resolutions": resolutions,
                "videoCodecs": video_codecs,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        enabled = d.pop("enabled")

        resolutions = []
        _resolutions = d.pop("resolutions")
        for resolutions_item_data in _resolutions:
            resolutions_item = HlsVideoResolution(resolutions_item_data)

            resolutions.append(resolutions_item)

        video_codecs = []
        _video_codecs = d.pop("videoCodecs")
        for video_codecs_item_data in _video_codecs:
            video_codecs_item = VideoCodec(video_codecs_item_data)

            video_codecs.append(video_codecs_item)

        admin_config_f_fmpeg_realtime_dto = cls(
            enabled=enabled,
            resolutions=resolutions,
            video_codecs=video_codecs,
        )

        admin_config_f_fmpeg_realtime_dto.additional_properties = d
        return admin_config_f_fmpeg_realtime_dto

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
