from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="MemoriesResponse")


@_attrs_define
class MemoriesResponse:
    """
    Attributes:
        duration (int): Memory duration in seconds
        enabled (bool): Whether memories are enabled
        sidebar_web (bool): Whether memories appear in web sidebar
    """

    duration: int
    enabled: bool
    sidebar_web: bool
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        duration = self.duration

        enabled = self.enabled

        sidebar_web = self.sidebar_web

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "duration": duration,
                "enabled": enabled,
                "sidebarWeb": sidebar_web,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        duration = d.pop("duration")

        enabled = d.pop("enabled")

        sidebar_web = d.pop("sidebarWeb")

        memories_response = cls(
            duration=duration,
            enabled=enabled,
            sidebar_web=sidebar_web,
        )

        memories_response.additional_properties = d
        return memories_response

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
