from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="LoginResponseDto")


@_attrs_define
class LoginResponseDto:
    """
    Attributes:
        access_token (str): Access token
        is_admin (bool): Is admin user
        is_onboarded (bool): Is onboarded
        name (None | str): User name
        profile_image_path (None | str): Profile image path
        should_change_password (bool): Should change password
        user_email (str): User email
        user_id (UUID): User ID
    """

    access_token: str
    is_admin: bool
    is_onboarded: bool
    name: None | str
    profile_image_path: None | str
    should_change_password: bool
    user_email: str
    user_id: UUID
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        access_token = self.access_token

        is_admin = self.is_admin

        is_onboarded = self.is_onboarded

        name: None | str
        name = self.name

        profile_image_path: None | str
        profile_image_path = self.profile_image_path

        should_change_password = self.should_change_password

        user_email = self.user_email

        user_id = str(self.user_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "accessToken": access_token,
                "isAdmin": is_admin,
                "isOnboarded": is_onboarded,
                "name": name,
                "profileImagePath": profile_image_path,
                "shouldChangePassword": should_change_password,
                "userEmail": user_email,
                "userId": user_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        access_token = d.pop("accessToken")

        is_admin = d.pop("isAdmin")

        is_onboarded = d.pop("isOnboarded")

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        def _parse_profile_image_path(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        profile_image_path = _parse_profile_image_path(d.pop("profileImagePath"))

        should_change_password = d.pop("shouldChangePassword")

        user_email = d.pop("userEmail")

        user_id = UUID(d.pop("userId"))

        login_response_dto = cls(
            access_token=access_token,
            is_admin=is_admin,
            is_onboarded=is_onboarded,
            name=name,
            profile_image_path=profile_image_path,
            should_change_password=should_change_password,
            user_email=user_email,
            user_id=user_id,
        )

        login_response_dto.additional_properties = d
        return login_response_dto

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
