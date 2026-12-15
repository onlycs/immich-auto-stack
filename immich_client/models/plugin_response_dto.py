from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.plugin_method_response_dto import PluginMethodResponseDto


T = TypeVar("T", bound="PluginResponseDto")


@_attrs_define
class PluginResponseDto:
    """
    Attributes:
        author (str): Plugin author
        created_at (str): Creation date
        description (str): Plugin description
        id (UUID): Plugin ID
        methods (list[PluginMethodResponseDto]): Plugin methods
        name (str): Plugin name
        title (str): Plugin title
        updated_at (str): Last update date
        version (str): Plugin version
    """

    author: str
    created_at: str
    description: str
    id: UUID
    methods: list[PluginMethodResponseDto]
    name: str
    title: str
    updated_at: str
    version: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        author = self.author

        created_at = self.created_at

        description = self.description

        id = str(self.id)

        methods = []
        for methods_item_data in self.methods:
            methods_item = methods_item_data.to_dict()
            methods.append(methods_item)

        name = self.name

        title = self.title

        updated_at = self.updated_at

        version = self.version

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "author": author,
                "createdAt": created_at,
                "description": description,
                "id": id,
                "methods": methods,
                "name": name,
                "title": title,
                "updatedAt": updated_at,
                "version": version,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.plugin_method_response_dto import PluginMethodResponseDto  # noqa: PLC0415

        d = dict(src_dict)
        author = d.pop("author")

        created_at = d.pop("createdAt")

        description = d.pop("description")

        id = UUID(d.pop("id"))

        methods = []
        _methods = d.pop("methods")
        for methods_item_data in _methods:
            methods_item = PluginMethodResponseDto.from_dict(methods_item_data)

            methods.append(methods_item)

        name = d.pop("name")

        title = d.pop("title")

        updated_at = d.pop("updatedAt")

        version = d.pop("version")

        plugin_response_dto = cls(
            author=author,
            created_at=created_at,
            description=description,
            id=id,
            methods=methods,
            name=name,
            title=title,
            updated_at=updated_at,
            version=version,
        )

        plugin_response_dto.additional_properties = d
        return plugin_response_dto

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
