from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.people_users_upsert_type import PeopleUsersUpsertType
from ..models.person_user_role import PersonUserRole
from ..types import UNSET, Unset

T = TypeVar("T", bound="PeopleUsersUpsertDto")


@_attrs_define
class PeopleUsersUpsertDto:
    """
    Attributes:
        role (PersonUserRole): Levels of access for managing people resources on behalf of another user.
        shared_with_ids (list[UUID]): User IDs that should be given access to the person
        person_ids (list[UUID] | Unset): Person IDs, required when type is omitted
        type_ (PeopleUsersUpsertType | Unset): Which people to update when personIds is omitted
    """

    role: PersonUserRole
    shared_with_ids: list[UUID]
    person_ids: list[UUID] | Unset = UNSET
    type_: PeopleUsersUpsertType | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        role = self.role.value

        shared_with_ids = []
        for shared_with_ids_item_data in self.shared_with_ids:
            shared_with_ids_item = str(shared_with_ids_item_data)
            shared_with_ids.append(shared_with_ids_item)

        person_ids: list[str] | Unset = UNSET
        if not isinstance(self.person_ids, Unset):
            person_ids = []
            for person_ids_item_data in self.person_ids:
                person_ids_item = str(person_ids_item_data)
                person_ids.append(person_ids_item)

        type_: str | Unset = UNSET
        if not isinstance(self.type_, Unset):
            type_ = self.type_.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "role": role,
                "sharedWithIds": shared_with_ids,
            }
        )
        if person_ids is not UNSET:
            field_dict["personIds"] = person_ids
        if type_ is not UNSET:
            field_dict["type"] = type_

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        role = PersonUserRole(d.pop("role"))

        shared_with_ids = []
        _shared_with_ids = d.pop("sharedWithIds")
        for shared_with_ids_item_data in _shared_with_ids:
            shared_with_ids_item = UUID(shared_with_ids_item_data)

            shared_with_ids.append(shared_with_ids_item)

        _person_ids = d.pop("personIds", UNSET)
        person_ids: list[UUID] | Unset = UNSET
        if _person_ids is not UNSET:
            person_ids = []
            for person_ids_item_data in _person_ids:
                person_ids_item = UUID(person_ids_item_data)

                person_ids.append(person_ids_item)

        _type_ = d.pop("type", UNSET)
        type_: PeopleUsersUpsertType | Unset
        if isinstance(_type_, Unset):
            type_ = UNSET
        else:
            type_ = PeopleUsersUpsertType(_type_)

        people_users_upsert_dto = cls(
            role=role,
            shared_with_ids=shared_with_ids,
            person_ids=person_ids,
            type_=type_,
        )

        people_users_upsert_dto.additional_properties = d
        return people_users_upsert_dto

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
