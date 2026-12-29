from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.user_avatar_color import UserAvatarColor
from ..types import UNSET, Unset

T = TypeVar("T", bound="UserAdminCreateDto")


@_attrs_define
class UserAdminCreateDto:
    """
    Attributes:
        email (str): User email
        name (None | str): User name
        avatar_color (None | Unset | UserAvatarColor):
        is_admin (bool | Unset): Grant admin privileges
        notify (bool | Unset): Send notification email
        password (str | Unset): User password (required unless OAuth is enabled)
        pin_code (None | str | Unset): PIN code Example: 123456.
        quota_size_in_bytes (int | None | Unset): Storage quota in bytes
        should_change_password (bool | Unset): Require password change on next login
        storage_label (None | str | Unset): Storage label
    """

    email: str
    name: None | str
    avatar_color: None | Unset | UserAvatarColor = UNSET
    is_admin: bool | Unset = UNSET
    notify: bool | Unset = UNSET
    password: str | Unset = UNSET
    pin_code: None | str | Unset = UNSET
    quota_size_in_bytes: int | None | Unset = UNSET
    should_change_password: bool | Unset = UNSET
    storage_label: None | str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        email = self.email

        name: None | str
        name = self.name

        avatar_color: None | str | Unset
        if isinstance(self.avatar_color, Unset):
            avatar_color = UNSET
        elif isinstance(self.avatar_color, UserAvatarColor):
            avatar_color = self.avatar_color.value
        else:
            avatar_color = self.avatar_color

        is_admin = self.is_admin

        notify = self.notify

        password = self.password

        pin_code: None | str | Unset
        if isinstance(self.pin_code, Unset):
            pin_code = UNSET
        else:
            pin_code = self.pin_code

        quota_size_in_bytes: int | None | Unset
        if isinstance(self.quota_size_in_bytes, Unset):
            quota_size_in_bytes = UNSET
        else:
            quota_size_in_bytes = self.quota_size_in_bytes

        should_change_password = self.should_change_password

        storage_label: None | str | Unset
        if isinstance(self.storage_label, Unset):
            storage_label = UNSET
        else:
            storage_label = self.storage_label

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "email": email,
                "name": name,
            }
        )
        if avatar_color is not UNSET:
            field_dict["avatarColor"] = avatar_color
        if is_admin is not UNSET:
            field_dict["isAdmin"] = is_admin
        if notify is not UNSET:
            field_dict["notify"] = notify
        if password is not UNSET:
            field_dict["password"] = password
        if pin_code is not UNSET:
            field_dict["pinCode"] = pin_code
        if quota_size_in_bytes is not UNSET:
            field_dict["quotaSizeInBytes"] = quota_size_in_bytes
        if should_change_password is not UNSET:
            field_dict["shouldChangePassword"] = should_change_password
        if storage_label is not UNSET:
            field_dict["storageLabel"] = storage_label

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        email = d.pop("email")

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        def _parse_avatar_color(data: object) -> None | Unset | UserAvatarColor:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                avatar_color_type_0 = UserAvatarColor(data)

                return avatar_color_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(None | Unset | UserAvatarColor, data)

        avatar_color = _parse_avatar_color(d.pop("avatarColor", UNSET))

        is_admin = d.pop("isAdmin", UNSET)

        notify = d.pop("notify", UNSET)

        password = d.pop("password", UNSET)

        def _parse_pin_code(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        pin_code = _parse_pin_code(d.pop("pinCode", UNSET))

        def _parse_quota_size_in_bytes(data: object) -> int | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(int | None | Unset, data)

        quota_size_in_bytes = _parse_quota_size_in_bytes(d.pop("quotaSizeInBytes", UNSET))

        should_change_password = d.pop("shouldChangePassword", UNSET)

        def _parse_storage_label(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        storage_label = _parse_storage_label(d.pop("storageLabel", UNSET))

        user_admin_create_dto = cls(
            email=email,
            name=name,
            avatar_color=avatar_color,
            is_admin=is_admin,
            notify=notify,
            password=password,
            pin_code=pin_code,
            quota_size_in_bytes=quota_size_in_bytes,
            should_change_password=should_change_password,
            storage_label=storage_label,
        )

        user_admin_create_dto.additional_properties = d
        return user_admin_create_dto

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
