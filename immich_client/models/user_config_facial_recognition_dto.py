from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="UserConfigFacialRecognitionDto")


@_attrs_define
class UserConfigFacialRecognitionDto:
    """
    Attributes:
        enabled (bool): Whether the task is enabled
        min_faces (int): Minimum number of faces required for recognition
    """

    enabled: bool
    min_faces: int
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        enabled = self.enabled

        min_faces = self.min_faces

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "enabled": enabled,
                "minFaces": min_faces,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        enabled = d.pop("enabled")

        min_faces = d.pop("minFaces")

        user_config_facial_recognition_dto = cls(
            enabled=enabled,
            min_faces=min_faces,
        )

        user_config_facial_recognition_dto.additional_properties = d
        return user_config_facial_recognition_dto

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
