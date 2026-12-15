from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.person_update_strategy import PersonUpdateStrategy
from ..types import UNSET, Unset

T = TypeVar("T", bound="PeopleUpdate")


@_attrs_define
class PeopleUpdate:
    """
    Attributes:
        enabled (bool | Unset): Whether people are enabled
        minimum_faces (int | Unset): People face threshold
        sidebar_web (bool | Unset): Whether people appear in web sidebar
        update_strategy (PersonUpdateStrategy | Unset): Which person records to update when editing a person
    """

    enabled: bool | Unset = UNSET
    minimum_faces: int | Unset = UNSET
    sidebar_web: bool | Unset = UNSET
    update_strategy: PersonUpdateStrategy | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        enabled = self.enabled

        minimum_faces = self.minimum_faces

        sidebar_web = self.sidebar_web

        update_strategy: str | Unset = UNSET
        if not isinstance(self.update_strategy, Unset):
            update_strategy = self.update_strategy.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if enabled is not UNSET:
            field_dict["enabled"] = enabled
        if minimum_faces is not UNSET:
            field_dict["minimumFaces"] = minimum_faces
        if sidebar_web is not UNSET:
            field_dict["sidebarWeb"] = sidebar_web
        if update_strategy is not UNSET:
            field_dict["updateStrategy"] = update_strategy

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        enabled = d.pop("enabled", UNSET)

        minimum_faces = d.pop("minimumFaces", UNSET)

        sidebar_web = d.pop("sidebarWeb", UNSET)

        _update_strategy = d.pop("updateStrategy", UNSET)
        update_strategy: PersonUpdateStrategy | Unset
        if isinstance(_update_strategy, Unset):
            update_strategy = UNSET
        else:
            update_strategy = PersonUpdateStrategy(_update_strategy)

        people_update = cls(
            enabled=enabled,
            minimum_faces=minimum_faces,
            sidebar_web=sidebar_web,
            update_strategy=update_strategy,
        )

        people_update.additional_properties = d
        return people_update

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
