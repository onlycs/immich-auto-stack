from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="UserConfigOAuthDto")


@_attrs_define
class UserConfigOAuthDto:
    """
    Attributes:
        auto_launch (bool): Auto launch
        button_text (str): Button text
        enabled (bool): Enabled
        account_management_url (str | Unset): Account management URL Default: ''.
    """

    auto_launch: bool
    button_text: str
    enabled: bool
    account_management_url: str | Unset = ""
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        auto_launch = self.auto_launch

        button_text = self.button_text

        enabled = self.enabled

        account_management_url = self.account_management_url

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "autoLaunch": auto_launch,
                "buttonText": button_text,
                "enabled": enabled,
            }
        )
        if account_management_url is not UNSET:
            field_dict["accountManagementUrl"] = account_management_url

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        auto_launch = d.pop("autoLaunch")

        button_text = d.pop("buttonText")

        enabled = d.pop("enabled")

        account_management_url = d.pop("accountManagementUrl", UNSET)

        user_config_o_auth_dto = cls(
            auto_launch=auto_launch,
            button_text=button_text,
            enabled=enabled,
            account_management_url=account_management_url,
        )

        user_config_o_auth_dto.additional_properties = d
        return user_config_o_auth_dto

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
