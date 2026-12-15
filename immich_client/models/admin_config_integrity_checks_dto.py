from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_integrity_checksum_job_dto import AdminConfigIntegrityChecksumJobDto
    from ..models.admin_config_integrity_job_dto import AdminConfigIntegrityJobDto


T = TypeVar("T", bound="AdminConfigIntegrityChecksDto")


@_attrs_define
class AdminConfigIntegrityChecksDto:
    """Integrity checks config

    Attributes:
        checksum_files (AdminConfigIntegrityChecksumJobDto): Integrity checksum job config
        missing_files (AdminConfigIntegrityJobDto): Integrity job config
        untracked_files (AdminConfigIntegrityJobDto): Integrity job config
    """

    checksum_files: AdminConfigIntegrityChecksumJobDto
    missing_files: AdminConfigIntegrityJobDto
    untracked_files: AdminConfigIntegrityJobDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        checksum_files = self.checksum_files.to_dict()

        missing_files = self.missing_files.to_dict()

        untracked_files = self.untracked_files.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "checksumFiles": checksum_files,
                "missingFiles": missing_files,
                "untrackedFiles": untracked_files,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_integrity_checksum_job_dto import AdminConfigIntegrityChecksumJobDto  # noqa: PLC0415
        from ..models.admin_config_integrity_job_dto import AdminConfigIntegrityJobDto  # noqa: PLC0415

        d = dict(src_dict)
        checksum_files = AdminConfigIntegrityChecksumJobDto.from_dict(d.pop("checksumFiles"))

        missing_files = AdminConfigIntegrityJobDto.from_dict(d.pop("missingFiles"))

        untracked_files = AdminConfigIntegrityJobDto.from_dict(d.pop("untrackedFiles"))

        admin_config_integrity_checks_dto = cls(
            checksum_files=checksum_files,
            missing_files=missing_files,
            untracked_files=untracked_files,
        )

        admin_config_integrity_checks_dto.additional_properties = d
        return admin_config_integrity_checks_dto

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
