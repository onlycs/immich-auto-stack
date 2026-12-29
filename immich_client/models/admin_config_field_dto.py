from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_field_source_dto import AdminConfigFieldSourceDto


T = TypeVar("T", bound="AdminConfigFieldDto")


@_attrs_define
class AdminConfigFieldDto:
    """Resolution details of a configuration property

    Attributes:
        env_name (str): Environment variable that overrides the property
        is_editable (bool): Whether the value can be changed, which is false when the config file or an environment
            variable sets it
        key (str): Dotted path of the property, for example "ffmpeg.crf"
        sources (list[AdminConfigFieldSourceDto]): Every source that defines the property, lowest priority first
        value (Any): Effective value
    """

    env_name: str
    is_editable: bool
    key: str
    sources: list[AdminConfigFieldSourceDto]
    value: Any
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        env_name = self.env_name

        is_editable = self.is_editable

        key = self.key

        sources = []
        for sources_item_data in self.sources:
            sources_item = sources_item_data.to_dict()
            sources.append(sources_item)

        value = self.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "envName": env_name,
                "isEditable": is_editable,
                "key": key,
                "sources": sources,
                "value": value,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_field_source_dto import AdminConfigFieldSourceDto  # noqa: PLC0415

        d = dict(src_dict)
        env_name = d.pop("envName")

        is_editable = d.pop("isEditable")

        key = d.pop("key")

        sources = []
        _sources = d.pop("sources")
        for sources_item_data in _sources:
            sources_item = AdminConfigFieldSourceDto.from_dict(sources_item_data)

            sources.append(sources_item)

        value = d.pop("value")

        admin_config_field_dto = cls(
            env_name=env_name,
            is_editable=is_editable,
            key=key,
            sources=sources,
            value=value,
        )

        admin_config_field_dto.additional_properties = d
        return admin_config_field_dto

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
