from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="RecentlyAddedUpdate")


@_attrs_define
class RecentlyAddedUpdate:
    """
    Attributes:
        sidebar_web (bool | Unset): Whether the recently added page appears in the web sidebar
    """

    sidebar_web: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        sidebar_web = self.sidebar_web

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if sidebar_web is not UNSET:
            field_dict["sidebarWeb"] = sidebar_web

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        sidebar_web = d.pop("sidebarWeb", UNSET)

        recently_added_update = cls(
            sidebar_web=sidebar_web,
        )

        recently_added_update.additional_properties = d
        return recently_added_update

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
