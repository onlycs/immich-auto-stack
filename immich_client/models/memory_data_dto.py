from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="MemoryDataDto")


@_attrs_define
class MemoryDataDto:
    """
    Attributes:
        year (int): Year of the memory
        person_id (UUID | Unset): Person ID (birthday memories)
        person_name (str | Unset): Name of the person when the memory was created (birthday memories)
    """

    year: int
    person_id: UUID | Unset = UNSET
    person_name: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        year = self.year

        person_id: str | Unset = UNSET
        if not isinstance(self.person_id, Unset):
            person_id = str(self.person_id)

        person_name = self.person_name

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "year": year,
            }
        )
        if person_id is not UNSET:
            field_dict["personId"] = person_id
        if person_name is not UNSET:
            field_dict["personName"] = person_name

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        year = d.pop("year")

        _person_id = d.pop("personId", UNSET)
        person_id: UUID | Unset
        if isinstance(_person_id, Unset):
            person_id = UNSET
        else:
            person_id = UUID(_person_id)

        person_name = d.pop("personName", UNSET)

        memory_data_dto = cls(
            year=year,
            person_id=person_id,
            person_name=person_name,
        )

        memory_data_dto.additional_properties = d
        return memory_data_dto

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
