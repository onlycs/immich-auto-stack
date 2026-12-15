from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="CreateProfileImageResponseDto")


@_attrs_define
class CreateProfileImageResponseDto:
    """
    Attributes:
        profile_changed_at (datetime.datetime): Profile image change date Example: 2024-01-01T00:00:00.000Z.
        profile_image_path (str): Profile image file path
        user_id (UUID): User ID
    """

    profile_changed_at: datetime.datetime
    profile_image_path: str
    user_id: UUID
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        profile_changed_at = self.profile_changed_at.isoformat()

        profile_image_path = self.profile_image_path

        user_id = str(self.user_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "profileChangedAt": profile_changed_at,
                "profileImagePath": profile_image_path,
                "userId": user_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        profile_changed_at = datetime.datetime.fromisoformat(d.pop("profileChangedAt"))

        profile_image_path = d.pop("profileImagePath")

        user_id = UUID(d.pop("userId"))

        create_profile_image_response_dto = cls(
            profile_changed_at=profile_changed_at,
            profile_image_path=profile_image_path,
            user_id=user_id,
        )

        create_profile_image_response_dto.additional_properties = d
        return create_profile_image_response_dto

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
