from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="AdminConfigFacialRecognitionDto")


@_attrs_define
class AdminConfigFacialRecognitionDto:
    """
    Attributes:
        enabled (bool): Whether the task is enabled
        max_distance (float): Maximum distance threshold for face recognition
        min_faces (int): Minimum number of faces required for recognition
        min_score (float): Minimum confidence score for face detection
        model_name (str): Name of the model to use
    """

    enabled: bool
    max_distance: float
    min_faces: int
    min_score: float
    model_name: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        enabled = self.enabled

        max_distance = self.max_distance

        min_faces = self.min_faces

        min_score = self.min_score

        model_name = self.model_name

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "enabled": enabled,
                "maxDistance": max_distance,
                "minFaces": min_faces,
                "minScore": min_score,
                "modelName": model_name,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        enabled = d.pop("enabled")

        max_distance = d.pop("maxDistance")

        min_faces = d.pop("minFaces")

        min_score = d.pop("minScore")

        model_name = d.pop("modelName")

        admin_config_facial_recognition_dto = cls(
            enabled=enabled,
            max_distance=max_distance,
            min_faces=min_faces,
            min_score=min_score,
            model_name=model_name,
        )

        admin_config_facial_recognition_dto.additional_properties = d
        return admin_config_facial_recognition_dto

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
