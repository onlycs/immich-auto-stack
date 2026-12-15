from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.admin_config_database_backup_dto import AdminConfigDatabaseBackupDto


T = TypeVar("T", bound="AdminConfigBackupsDto")


@_attrs_define
class AdminConfigBackupsDto:
    """
    Attributes:
        database (AdminConfigDatabaseBackupDto):
        beta (bool | Unset): Whether the backups feature is enabled
    """

    database: AdminConfigDatabaseBackupDto
    beta: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        database = self.database.to_dict()

        beta = self.beta

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "database": database,
            }
        )
        if beta is not UNSET:
            field_dict["beta"] = beta

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_database_backup_dto import AdminConfigDatabaseBackupDto  # noqa: PLC0415

        d = dict(src_dict)
        database = AdminConfigDatabaseBackupDto.from_dict(d.pop("database"))

        beta = d.pop("beta", UNSET)

        admin_config_backups_dto = cls(
            database=database,
            beta=beta,
        )

        admin_config_backups_dto.additional_properties = d
        return admin_config_backups_dto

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
