from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_library_scan_dto import AdminConfigLibraryScanDto
    from ..models.admin_config_library_watch_dto import AdminConfigLibraryWatchDto


T = TypeVar("T", bound="AdminConfigLibraryDto")


@_attrs_define
class AdminConfigLibraryDto:
    """
    Attributes:
        scan (AdminConfigLibraryScanDto):
        watch (AdminConfigLibraryWatchDto):
    """

    scan: AdminConfigLibraryScanDto
    watch: AdminConfigLibraryWatchDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        scan = self.scan.to_dict()

        watch = self.watch.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "scan": scan,
                "watch": watch,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_library_scan_dto import AdminConfigLibraryScanDto  # noqa: PLC0415
        from ..models.admin_config_library_watch_dto import AdminConfigLibraryWatchDto  # noqa: PLC0415

        d = dict(src_dict)
        scan = AdminConfigLibraryScanDto.from_dict(d.pop("scan"))

        watch = AdminConfigLibraryWatchDto.from_dict(d.pop("watch"))

        admin_config_library_dto = cls(
            scan=scan,
            watch=watch,
        )

        admin_config_library_dto.additional_properties = d
        return admin_config_library_dto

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
