from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.image_effort import ImageEffort
from ..models.image_format import ImageFormat
from ..types import UNSET, Unset

T = TypeVar("T", bound="AdminConfigGeneratedFullsizeImageDto")


@_attrs_define
class AdminConfigGeneratedFullsizeImageDto:
    """
    Attributes:
        effort (ImageEffort): Image effort
        enabled (bool): Enabled
        format_ (ImageFormat): Image format
        quality (int): Quality
        progressive (bool | Unset): Progressive
    """

    effort: ImageEffort
    enabled: bool
    format_: ImageFormat
    quality: int
    progressive: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        effort = self.effort.value

        enabled = self.enabled

        format_ = self.format_.value

        quality = self.quality

        progressive = self.progressive

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "effort": effort,
                "enabled": enabled,
                "format": format_,
                "quality": quality,
            }
        )
        if progressive is not UNSET:
            field_dict["progressive"] = progressive

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        effort = ImageEffort(d.pop("effort"))

        enabled = d.pop("enabled")

        format_ = ImageFormat(d.pop("format"))

        quality = d.pop("quality")

        progressive = d.pop("progressive", UNSET)

        admin_config_generated_fullsize_image_dto = cls(
            effort=effort,
            enabled=enabled,
            format_=format_,
            quality=quality,
            progressive=progressive,
        )

        admin_config_generated_fullsize_image_dto.additional_properties = d
        return admin_config_generated_fullsize_image_dto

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
