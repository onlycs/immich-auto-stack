from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.person_user_role import PersonUserRole
from ..models.user_avatar_color import UserAvatarColor

T = TypeVar("T", bound="PeopleUserResponseDto")


@_attrs_define
class PeopleUserResponseDto:
    """
    Attributes:
        avatar_color (UserAvatarColor): User avatar color
        email (str): User email
        id (UUID): User ID
        name (None | str): User name
        profile_changed_at (datetime.datetime): Profile change date
        profile_image_path (None | str): Profile image path
        role (PersonUserRole): Levels of access for managing people resources on behalf of another user.
    """

    avatar_color: UserAvatarColor
    email: str
    id: UUID
    name: None | str
    profile_changed_at: datetime.datetime
    profile_image_path: None | str
    role: PersonUserRole
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        avatar_color = self.avatar_color.value

        email = self.email

        id = str(self.id)

        name: None | str
        name = self.name

        profile_changed_at = self.profile_changed_at.isoformat()

        profile_image_path: None | str
        profile_image_path = self.profile_image_path

        role = self.role.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "avatarColor": avatar_color,
                "email": email,
                "id": id,
                "name": name,
                "profileChangedAt": profile_changed_at,
                "profileImagePath": profile_image_path,
                "role": role,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        avatar_color = UserAvatarColor(d.pop("avatarColor"))

        email = d.pop("email")

        id = UUID(d.pop("id"))

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        profile_changed_at = datetime.datetime.fromisoformat(d.pop("profileChangedAt"))

        def _parse_profile_image_path(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        profile_image_path = _parse_profile_image_path(d.pop("profileImagePath"))

        role = PersonUserRole(d.pop("role"))

        people_user_response_dto = cls(
            avatar_color=avatar_color,
            email=email,
            id=id,
            name=name,
            profile_changed_at=profile_changed_at,
            profile_image_path=profile_image_path,
            role=role,
        )

        people_user_response_dto.additional_properties = d
        return people_user_response_dto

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
