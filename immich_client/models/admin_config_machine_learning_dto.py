from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_clip_dto import AdminConfigClipDto
    from ..models.admin_config_duplicate_detection_dto import AdminConfigDuplicateDetectionDto
    from ..models.admin_config_facial_recognition_dto import AdminConfigFacialRecognitionDto
    from ..models.admin_config_machine_learning_availability_checks_dto import (
        AdminConfigMachineLearningAvailabilityChecksDto,
    )
    from ..models.admin_config_ocr_dto import AdminConfigOcrDto


T = TypeVar("T", bound="AdminConfigMachineLearningDto")


@_attrs_define
class AdminConfigMachineLearningDto:
    """
    Attributes:
        availability_checks (AdminConfigMachineLearningAvailabilityChecksDto):
        clip (AdminConfigClipDto):
        duplicate_detection (AdminConfigDuplicateDetectionDto):
        enabled (bool): Enabled
        facial_recognition (AdminConfigFacialRecognitionDto):
        ocr (AdminConfigOcrDto):
        urls (list[str]): ML service URLs
    """

    availability_checks: AdminConfigMachineLearningAvailabilityChecksDto
    clip: AdminConfigClipDto
    duplicate_detection: AdminConfigDuplicateDetectionDto
    enabled: bool
    facial_recognition: AdminConfigFacialRecognitionDto
    ocr: AdminConfigOcrDto
    urls: list[str]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        availability_checks = self.availability_checks.to_dict()

        clip = self.clip.to_dict()

        duplicate_detection = self.duplicate_detection.to_dict()

        enabled = self.enabled

        facial_recognition = self.facial_recognition.to_dict()

        ocr = self.ocr.to_dict()

        urls = self.urls

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "availabilityChecks": availability_checks,
                "clip": clip,
                "duplicateDetection": duplicate_detection,
                "enabled": enabled,
                "facialRecognition": facial_recognition,
                "ocr": ocr,
                "urls": urls,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_clip_dto import AdminConfigClipDto  # noqa: PLC0415
        from ..models.admin_config_duplicate_detection_dto import AdminConfigDuplicateDetectionDto  # noqa: PLC0415
        from ..models.admin_config_facial_recognition_dto import AdminConfigFacialRecognitionDto  # noqa: PLC0415
        from ..models.admin_config_machine_learning_availability_checks_dto import (
            AdminConfigMachineLearningAvailabilityChecksDto,  # noqa: PLC0415
        )
        from ..models.admin_config_ocr_dto import AdminConfigOcrDto  # noqa: PLC0415

        d = dict(src_dict)
        availability_checks = AdminConfigMachineLearningAvailabilityChecksDto.from_dict(d.pop("availabilityChecks"))

        clip = AdminConfigClipDto.from_dict(d.pop("clip"))

        duplicate_detection = AdminConfigDuplicateDetectionDto.from_dict(d.pop("duplicateDetection"))

        enabled = d.pop("enabled")

        facial_recognition = AdminConfigFacialRecognitionDto.from_dict(d.pop("facialRecognition"))

        ocr = AdminConfigOcrDto.from_dict(d.pop("ocr"))

        urls = cast(list[str], d.pop("urls"))

        admin_config_machine_learning_dto = cls(
            availability_checks=availability_checks,
            clip=clip,
            duplicate_detection=duplicate_detection,
            enabled=enabled,
            facial_recognition=facial_recognition,
            ocr=ocr,
            urls=urls,
        )

        admin_config_machine_learning_dto.additional_properties = d
        return admin_config_machine_learning_dto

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
