from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.maintenance_action import MaintenanceAction
from ..types import UNSET, Unset

T = TypeVar("T", bound="SetMaintenanceModeDto")


@_attrs_define
class SetMaintenanceModeDto:
    """
    Attributes:
        action (MaintenanceAction): Maintenance action
        restore_backup_filename (str | Unset): Restore backup filename
        rollback_repository_id (str | Unset): Rollback repository ID
        rollback_snapshot_id (str | Unset): Rollback snapshot ID
    """

    action: MaintenanceAction
    restore_backup_filename: str | Unset = UNSET
    rollback_repository_id: str | Unset = UNSET
    rollback_snapshot_id: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        action = self.action.value

        restore_backup_filename = self.restore_backup_filename

        rollback_repository_id = self.rollback_repository_id

        rollback_snapshot_id = self.rollback_snapshot_id

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "action": action,
            }
        )
        if restore_backup_filename is not UNSET:
            field_dict["restoreBackupFilename"] = restore_backup_filename
        if rollback_repository_id is not UNSET:
            field_dict["rollbackRepositoryId"] = rollback_repository_id
        if rollback_snapshot_id is not UNSET:
            field_dict["rollbackSnapshotId"] = rollback_snapshot_id

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        action = MaintenanceAction(d.pop("action"))

        restore_backup_filename = d.pop("restoreBackupFilename", UNSET)

        rollback_repository_id = d.pop("rollbackRepositoryId", UNSET)

        rollback_snapshot_id = d.pop("rollbackSnapshotId", UNSET)

        set_maintenance_mode_dto = cls(
            action=action,
            restore_backup_filename=restore_backup_filename,
            rollback_repository_id=rollback_repository_id,
            rollback_snapshot_id=rollback_snapshot_id,
        )

        set_maintenance_mode_dto.additional_properties = d
        return set_maintenance_mode_dto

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
