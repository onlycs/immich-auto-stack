from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="PersonUsersDeleteDtoItem")


@_attrs_define
class PersonUsersDeleteDtoItem:
    """
    Attributes:
        person_id (UUID): Person ID
        shared_with_id (UUID): User ID of the user that was given access to the person
        shared_by_id (UUID | Unset): User ID of the user that gave access to the person
    """

    person_id: UUID
    shared_with_id: UUID
    shared_by_id: UUID | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        person_id = str(self.person_id)

        shared_with_id = str(self.shared_with_id)

        shared_by_id: str | Unset = UNSET
        if not isinstance(self.shared_by_id, Unset):
            shared_by_id = str(self.shared_by_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "personId": person_id,
                "sharedWithId": shared_with_id,
            }
        )
        if shared_by_id is not UNSET:
            field_dict["sharedById"] = shared_by_id

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        person_id = UUID(d.pop("personId"))

        shared_with_id = UUID(d.pop("sharedWithId"))

        _shared_by_id = d.pop("sharedById", UNSET)
        shared_by_id: UUID | Unset
        if isinstance(_shared_by_id, Unset):
            shared_by_id = UNSET
        else:
            shared_by_id = UUID(_shared_by_id)

        person_users_delete_dto_item = cls(
            person_id=person_id,
            shared_with_id=shared_with_id,
            shared_by_id=shared_by_id,
        )

        person_users_delete_dto_item.additional_properties = d
        return person_users_delete_dto_item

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
