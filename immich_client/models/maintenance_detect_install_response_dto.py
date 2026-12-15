from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.maintenance_detect_install_storage_folder_dto import MaintenanceDetectInstallStorageFolderDto


T = TypeVar("T", bound="MaintenanceDetectInstallResponseDto")


@_attrs_define
class MaintenanceDetectInstallResponseDto:
    """
    Attributes:
        storage (list[MaintenanceDetectInstallStorageFolderDto]):
    """

    storage: list[MaintenanceDetectInstallStorageFolderDto]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        storage = []
        for storage_item_data in self.storage:
            storage_item = storage_item_data.to_dict()
            storage.append(storage_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "storage": storage,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.maintenance_detect_install_storage_folder_dto import MaintenanceDetectInstallStorageFolderDto  # noqa: PLC0415

        d = dict(src_dict)
        storage = []
        _storage = d.pop("storage")
        for storage_item_data in _storage:
            storage_item = MaintenanceDetectInstallStorageFolderDto.from_dict(storage_item_data)

            storage.append(storage_item)

        maintenance_detect_install_response_dto = cls(
            storage=storage,
        )

        maintenance_detect_install_response_dto.additional_properties = d
        return maintenance_detect_install_response_dto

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
