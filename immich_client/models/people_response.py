from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.person_update_strategy import PersonUpdateStrategy
from ..types import UNSET, Unset

T = TypeVar("T", bound="PeopleResponse")


@_attrs_define
class PeopleResponse:
    """
    Attributes:
        enabled (bool): Whether people are enabled
        sidebar_web (bool): Whether people appear in web sidebar
        update_strategy (PersonUpdateStrategy): Which person records to update when editing a person
        minimum_faces (int | Unset): People face threshold
    """

    enabled: bool
    sidebar_web: bool
    update_strategy: PersonUpdateStrategy
    minimum_faces: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        enabled = self.enabled

        sidebar_web = self.sidebar_web

        update_strategy = self.update_strategy.value

        minimum_faces = self.minimum_faces

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "enabled": enabled,
                "sidebarWeb": sidebar_web,
                "updateStrategy": update_strategy,
            }
        )
        if minimum_faces is not UNSET:
            field_dict["minimumFaces"] = minimum_faces

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        enabled = d.pop("enabled")

        sidebar_web = d.pop("sidebarWeb")

        update_strategy = PersonUpdateStrategy(d.pop("updateStrategy"))

        minimum_faces = d.pop("minimumFaces", UNSET)

        people_response = cls(
            enabled=enabled,
            sidebar_web=sidebar_web,
            update_strategy=update_strategy,
            minimum_faces=minimum_faces,
        )

        people_response.additional_properties = d
        return people_response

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
