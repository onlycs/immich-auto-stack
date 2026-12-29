from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="AdminConfigAppriseDto")


@_attrs_define
class AdminConfigAppriseDto:
    """
    Attributes:
        config_id (str): Apprise configuration ID the username and password belong to
        enabled (bool): Whether Apprise notifications are enabled
        password (str): Apprise API password
        timeout (int): Request timeout in seconds
        url (str): Apprise API server URL
        username (str): Apprise API username
    """

    config_id: str
    enabled: bool
    password: str
    timeout: int
    url: str
    username: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        config_id = self.config_id

        enabled = self.enabled

        password = self.password

        timeout = self.timeout

        url = self.url

        username = self.username

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "configId": config_id,
                "enabled": enabled,
                "password": password,
                "timeout": timeout,
                "url": url,
                "username": username,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        config_id = d.pop("configId")

        enabled = d.pop("enabled")

        password = d.pop("password")

        timeout = d.pop("timeout")

        url = d.pop("url")

        username = d.pop("username")

        admin_config_apprise_dto = cls(
            config_id=config_id,
            enabled=enabled,
            password=password,
            timeout=timeout,
            url=url,
            username=username,
        )

        admin_config_apprise_dto.additional_properties = d
        return admin_config_apprise_dto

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
