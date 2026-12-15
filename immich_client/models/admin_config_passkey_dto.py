from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="AdminConfigPasskeyDto")


@_attrs_define
class AdminConfigPasskeyDto:
    """
    Attributes:
        additional_domains (list[str]): Additional domains
        domain (None | str): Passkey domain
        enabled (bool): Enabled
    """

    additional_domains: list[str]
    domain: None | str
    enabled: bool
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        additional_domains = self.additional_domains

        domain: None | str
        domain = self.domain

        enabled = self.enabled

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "additionalDomains": additional_domains,
                "domain": domain,
                "enabled": enabled,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        additional_domains = cast(list[str], d.pop("additionalDomains"))

        def _parse_domain(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        domain = _parse_domain(d.pop("domain"))

        enabled = d.pop("enabled")

        admin_config_passkey_dto = cls(
            additional_domains=additional_domains,
            domain=domain,
            enabled=enabled,
        )

        admin_config_passkey_dto.additional_properties = d
        return admin_config_passkey_dto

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
