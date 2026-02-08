from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.plugin_context_type import PluginContextType
from ..models.plugin_trigger_type import PluginTriggerType

T = TypeVar("T", bound="PluginTriggerResponseDto")


@_attrs_define
class PluginTriggerResponseDto:
    """
    Attributes:
        context_type (PluginContextType): Context type
        type_ (PluginTriggerType): Trigger type
    """

    context_type: PluginContextType
    type_: PluginTriggerType
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        context_type = self.context_type.value

        type_ = self.type_.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "contextType": context_type,
                "type": type_,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        context_type = PluginContextType(d.pop("contextType"))

        type_ = PluginTriggerType(d.pop("type"))

        plugin_trigger_response_dto = cls(
            context_type=context_type,
            type_=type_,
        )

        plugin_trigger_response_dto.additional_properties = d
        return plugin_trigger_response_dto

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
