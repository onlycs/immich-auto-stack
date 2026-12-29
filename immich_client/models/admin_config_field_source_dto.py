from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.config_source import ConfigSource

T = TypeVar("T", bound="AdminConfigFieldSourceDto")


@_attrs_define
class AdminConfigFieldSourceDto:
    """Value of a configuration property from one source

    Attributes:
        source (ConfigSource): Where a configuration value comes from
        value (Any): Value defined by this source
    """

    source: ConfigSource
    value: Any
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        source = self.source.value

        value = self.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "source": source,
                "value": value,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        source = ConfigSource(d.pop("source"))

        value = d.pop("value")

        admin_config_field_source_dto = cls(
            source=source,
            value=value,
        )

        admin_config_field_source_dto.additional_properties = d
        return admin_config_field_source_dto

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
