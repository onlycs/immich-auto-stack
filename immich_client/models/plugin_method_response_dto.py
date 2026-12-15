from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_type import WorkflowType
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.plugin_method_response_dto_schema import PluginMethodResponseDtoSchema


T = TypeVar("T", bound="PluginMethodResponseDto")


@_attrs_define
class PluginMethodResponseDto:
    """
    Attributes:
        description (str): Description
        host_functions (bool):
        key (str): Key
        name (str): Name
        title (str): Title
        types (list[WorkflowType]): Workflow types
        ui_hints (list[str]): Ui hints
        schema (PluginMethodResponseDtoSchema | Unset):
    """

    description: str
    host_functions: bool
    key: str
    name: str
    title: str
    types: list[WorkflowType]
    ui_hints: list[str]
    schema: PluginMethodResponseDtoSchema | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        description = self.description

        host_functions = self.host_functions

        key = self.key

        name = self.name

        title = self.title

        types = []
        for types_item_data in self.types:
            types_item = types_item_data.value
            types.append(types_item)

        ui_hints = self.ui_hints

        schema: dict[str, Any] | Unset = UNSET
        if not isinstance(self.schema, Unset):
            schema = self.schema.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "description": description,
                "hostFunctions": host_functions,
                "key": key,
                "name": name,
                "title": title,
                "types": types,
                "uiHints": ui_hints,
            }
        )
        if schema is not UNSET:
            field_dict["schema"] = schema

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.plugin_method_response_dto_schema import PluginMethodResponseDtoSchema  # noqa: PLC0415

        d = dict(src_dict)
        description = d.pop("description")

        host_functions = d.pop("hostFunctions")

        key = d.pop("key")

        name = d.pop("name")

        title = d.pop("title")

        types = []
        _types = d.pop("types")
        for types_item_data in _types:
            types_item = WorkflowType(types_item_data)

            types.append(types_item)

        ui_hints = cast(list[str], d.pop("uiHints"))

        _schema = d.pop("schema", UNSET)
        schema: PluginMethodResponseDtoSchema | Unset
        if isinstance(_schema, Unset):
            schema = UNSET
        else:
            schema = PluginMethodResponseDtoSchema.from_dict(_schema)

        plugin_method_response_dto = cls(
            description=description,
            host_functions=host_functions,
            key=key,
            name=name,
            title=title,
            types=types,
            ui_hints=ui_hints,
            schema=schema,
        )

        plugin_method_response_dto.additional_properties = d
        return plugin_method_response_dto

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
