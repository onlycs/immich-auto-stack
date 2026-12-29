from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.person_user_role import PersonUserRole

T = TypeVar("T", bound="PersonOtherResponseDto")


@_attrs_define
class PersonOtherResponseDto:
    """
    Attributes:
        birth_date (None | str):
        name (None | str):
        role (PersonUserRole): Levels of access for managing people resources on behalf of another user.
        shared_by_id (UUID):
    """

    birth_date: None | str
    name: None | str
    role: PersonUserRole
    shared_by_id: UUID
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        birth_date: None | str
        birth_date = self.birth_date

        name: None | str
        name = self.name

        role = self.role.value

        shared_by_id = str(self.shared_by_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "birthDate": birth_date,
                "name": name,
                "role": role,
                "sharedById": shared_by_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)

        def _parse_birth_date(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        birth_date = _parse_birth_date(d.pop("birthDate"))

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        role = PersonUserRole(d.pop("role"))

        shared_by_id = UUID(d.pop("sharedById"))

        person_other_response_dto = cls(
            birth_date=birth_date,
            name=name,
            role=role,
            shared_by_id=shared_by_id,
        )

        person_other_response_dto.additional_properties = d
        return person_other_response_dto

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
