from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.maintenance_action import MaintenanceAction
from ..types import UNSET, Unset

T = TypeVar("T", bound="MaintenanceStatusResponseDto")


@_attrs_define
class MaintenanceStatusResponseDto:
    """
    Attributes:
        action (MaintenanceAction): Maintenance action
        active (bool):
        error (str | Unset):
        progress (float | Unset):
        task (str | Unset):
    """

    action: MaintenanceAction
    active: bool
    error: str | Unset = UNSET
    progress: float | Unset = UNSET
    task: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        action = self.action.value

        active = self.active

        error = self.error

        progress = self.progress

        task = self.task

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "action": action,
                "active": active,
            }
        )
        if error is not UNSET:
            field_dict["error"] = error
        if progress is not UNSET:
            field_dict["progress"] = progress
        if task is not UNSET:
            field_dict["task"] = task

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        action = MaintenanceAction(d.pop("action"))

        active = d.pop("active")

        error = d.pop("error", UNSET)

        progress = d.pop("progress", UNSET)

        task = d.pop("task", UNSET)

        maintenance_status_response_dto = cls(
            action=action,
            active=active,
            error=error,
            progress=progress,
            task=task,
        )

        maintenance_status_response_dto.additional_properties = d
        return maintenance_status_response_dto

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
