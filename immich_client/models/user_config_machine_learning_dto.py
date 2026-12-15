from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.user_config_clip_dto import UserConfigClipDto
    from ..models.user_config_duplicate_detection_dto import UserConfigDuplicateDetectionDto
    from ..models.user_config_facial_recognition_dto import UserConfigFacialRecognitionDto
    from ..models.user_config_ocr_dto import UserConfigOcrDto


T = TypeVar("T", bound="UserConfigMachineLearningDto")


@_attrs_define
class UserConfigMachineLearningDto:
    """
    Attributes:
        clip (UserConfigClipDto):
        duplicate_detection (UserConfigDuplicateDetectionDto):
        enabled (bool): Enabled
        facial_recognition (UserConfigFacialRecognitionDto):
        ocr (UserConfigOcrDto):
    """

    clip: UserConfigClipDto
    duplicate_detection: UserConfigDuplicateDetectionDto
    enabled: bool
    facial_recognition: UserConfigFacialRecognitionDto
    ocr: UserConfigOcrDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        clip = self.clip.to_dict()

        duplicate_detection = self.duplicate_detection.to_dict()

        enabled = self.enabled

        facial_recognition = self.facial_recognition.to_dict()

        ocr = self.ocr.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "clip": clip,
                "duplicateDetection": duplicate_detection,
                "enabled": enabled,
                "facialRecognition": facial_recognition,
                "ocr": ocr,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.user_config_clip_dto import UserConfigClipDto  # noqa: PLC0415
        from ..models.user_config_duplicate_detection_dto import UserConfigDuplicateDetectionDto  # noqa: PLC0415
        from ..models.user_config_facial_recognition_dto import UserConfigFacialRecognitionDto  # noqa: PLC0415
        from ..models.user_config_ocr_dto import UserConfigOcrDto  # noqa: PLC0415

        d = dict(src_dict)
        clip = UserConfigClipDto.from_dict(d.pop("clip"))

        duplicate_detection = UserConfigDuplicateDetectionDto.from_dict(d.pop("duplicateDetection"))

        enabled = d.pop("enabled")

        facial_recognition = UserConfigFacialRecognitionDto.from_dict(d.pop("facialRecognition"))

        ocr = UserConfigOcrDto.from_dict(d.pop("ocr"))

        user_config_machine_learning_dto = cls(
            clip=clip,
            duplicate_detection=duplicate_detection,
            enabled=enabled,
            facial_recognition=facial_recognition,
            ocr=ocr,
        )

        user_config_machine_learning_dto.additional_properties = d
        return user_config_machine_learning_dto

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
