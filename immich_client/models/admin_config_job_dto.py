from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_job_settings_dto import AdminConfigJobSettingsDto


T = TypeVar("T", bound="AdminConfigJobDto")


@_attrs_define
class AdminConfigJobDto:
    """
    Attributes:
        background_task (AdminConfigJobSettingsDto):
        editor (AdminConfigJobSettingsDto):
        face_detection (AdminConfigJobSettingsDto):
        integrity_check (AdminConfigJobSettingsDto):
        library (AdminConfigJobSettingsDto):
        metadata_extraction (AdminConfigJobSettingsDto):
        migration (AdminConfigJobSettingsDto):
        notifications (AdminConfigJobSettingsDto):
        ocr (AdminConfigJobSettingsDto):
        search (AdminConfigJobSettingsDto):
        sidecar (AdminConfigJobSettingsDto):
        smart_search (AdminConfigJobSettingsDto):
        thumbnail_generation (AdminConfigJobSettingsDto):
        video_conversion (AdminConfigJobSettingsDto):
        workflow (AdminConfigJobSettingsDto):
    """

    background_task: AdminConfigJobSettingsDto
    editor: AdminConfigJobSettingsDto
    face_detection: AdminConfigJobSettingsDto
    integrity_check: AdminConfigJobSettingsDto
    library: AdminConfigJobSettingsDto
    metadata_extraction: AdminConfigJobSettingsDto
    migration: AdminConfigJobSettingsDto
    notifications: AdminConfigJobSettingsDto
    ocr: AdminConfigJobSettingsDto
    search: AdminConfigJobSettingsDto
    sidecar: AdminConfigJobSettingsDto
    smart_search: AdminConfigJobSettingsDto
    thumbnail_generation: AdminConfigJobSettingsDto
    video_conversion: AdminConfigJobSettingsDto
    workflow: AdminConfigJobSettingsDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        background_task = self.background_task.to_dict()

        editor = self.editor.to_dict()

        face_detection = self.face_detection.to_dict()

        integrity_check = self.integrity_check.to_dict()

        library = self.library.to_dict()

        metadata_extraction = self.metadata_extraction.to_dict()

        migration = self.migration.to_dict()

        notifications = self.notifications.to_dict()

        ocr = self.ocr.to_dict()

        search = self.search.to_dict()

        sidecar = self.sidecar.to_dict()

        smart_search = self.smart_search.to_dict()

        thumbnail_generation = self.thumbnail_generation.to_dict()

        video_conversion = self.video_conversion.to_dict()

        workflow = self.workflow.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "backgroundTask": background_task,
                "editor": editor,
                "faceDetection": face_detection,
                "integrityCheck": integrity_check,
                "library": library,
                "metadataExtraction": metadata_extraction,
                "migration": migration,
                "notifications": notifications,
                "ocr": ocr,
                "search": search,
                "sidecar": sidecar,
                "smartSearch": smart_search,
                "thumbnailGeneration": thumbnail_generation,
                "videoConversion": video_conversion,
                "workflow": workflow,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_job_settings_dto import AdminConfigJobSettingsDto  # noqa: PLC0415

        d = dict(src_dict)
        background_task = AdminConfigJobSettingsDto.from_dict(d.pop("backgroundTask"))

        editor = AdminConfigJobSettingsDto.from_dict(d.pop("editor"))

        face_detection = AdminConfigJobSettingsDto.from_dict(d.pop("faceDetection"))

        integrity_check = AdminConfigJobSettingsDto.from_dict(d.pop("integrityCheck"))

        library = AdminConfigJobSettingsDto.from_dict(d.pop("library"))

        metadata_extraction = AdminConfigJobSettingsDto.from_dict(d.pop("metadataExtraction"))

        migration = AdminConfigJobSettingsDto.from_dict(d.pop("migration"))

        notifications = AdminConfigJobSettingsDto.from_dict(d.pop("notifications"))

        ocr = AdminConfigJobSettingsDto.from_dict(d.pop("ocr"))

        search = AdminConfigJobSettingsDto.from_dict(d.pop("search"))

        sidecar = AdminConfigJobSettingsDto.from_dict(d.pop("sidecar"))

        smart_search = AdminConfigJobSettingsDto.from_dict(d.pop("smartSearch"))

        thumbnail_generation = AdminConfigJobSettingsDto.from_dict(d.pop("thumbnailGeneration"))

        video_conversion = AdminConfigJobSettingsDto.from_dict(d.pop("videoConversion"))

        workflow = AdminConfigJobSettingsDto.from_dict(d.pop("workflow"))

        admin_config_job_dto = cls(
            background_task=background_task,
            editor=editor,
            face_detection=face_detection,
            integrity_check=integrity_check,
            library=library,
            metadata_extraction=metadata_extraction,
            migration=migration,
            notifications=notifications,
            ocr=ocr,
            search=search,
            sidecar=sidecar,
            smart_search=smart_search,
            thumbnail_generation=thumbnail_generation,
            video_conversion=video_conversion,
            workflow=workflow,
        )

        admin_config_job_dto.additional_properties = d
        return admin_config_job_dto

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
