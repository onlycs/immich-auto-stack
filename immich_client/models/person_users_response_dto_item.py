from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.person_user_role import PersonUserRole

if TYPE_CHECKING:
    from ..models.user_response_dto import UserResponseDto


T = TypeVar("T", bound="PersonUsersResponseDtoItem")


@_attrs_define
class PersonUsersResponseDtoItem:
    """
    Attributes:
        person_id (UUID): Person ID
        role (PersonUserRole): Levels of access for managing people resources on behalf of another user.
        shared_by (UserResponseDto):
        shared_by_id (UUID): User ID of the user that gave access to this person
        shared_with (UserResponseDto):
        shared_with_id (UUID): User ID of the user that was given access to this person
    """

    person_id: UUID
    role: PersonUserRole
    shared_by: UserResponseDto
    shared_by_id: UUID
    shared_with: UserResponseDto
    shared_with_id: UUID
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        person_id = str(self.person_id)

        role = self.role.value

        shared_by = self.shared_by.to_dict()

        shared_by_id = str(self.shared_by_id)

        shared_with = self.shared_with.to_dict()

        shared_with_id = str(self.shared_with_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "personId": person_id,
                "role": role,
                "sharedBy": shared_by,
                "sharedById": shared_by_id,
                "sharedWith": shared_with,
                "sharedWithId": shared_with_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.user_response_dto import UserResponseDto  # noqa: PLC0415

        d = dict(src_dict)
        person_id = UUID(d.pop("personId"))

        role = PersonUserRole(d.pop("role"))

        shared_by = UserResponseDto.from_dict(d.pop("sharedBy"))

        shared_by_id = UUID(d.pop("sharedById"))

        shared_with = UserResponseDto.from_dict(d.pop("sharedWith"))

        shared_with_id = UUID(d.pop("sharedWithId"))

        person_users_response_dto_item = cls(
            person_id=person_id,
            role=role,
            shared_by=shared_by,
            shared_by_id=shared_by_id,
            shared_with=shared_with,
            shared_with_id=shared_with_id,
        )

        person_users_response_dto_item.additional_properties = d
        return person_users_response_dto_item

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
