from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_file_type import AssetFileType

T = TypeVar("T", bound="AssetFileResponseDto")


@_attrs_define
class AssetFileResponseDto:
    """
    Attributes:
        created_at (datetime.datetime): Creation date Example: 2024-01-01T00:00:00.000Z.
        id (UUID): Asset file ID
        is_edited (bool): The file was generated from an edit
        is_progressive (bool): The file is a progressively encoded JPEG
        is_transparent (bool): The file is transparent
        path (str): File path
        type_ (AssetFileType): Type of file
        updated_at (datetime.datetime): Update date Example: 2024-01-01T00:00:00.000Z.
    """

    created_at: datetime.datetime
    id: UUID
    is_edited: bool
    is_progressive: bool
    is_transparent: bool
    path: str
    type_: AssetFileType
    updated_at: datetime.datetime
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        created_at = self.created_at.isoformat()

        id = str(self.id)

        is_edited = self.is_edited

        is_progressive = self.is_progressive

        is_transparent = self.is_transparent

        path = self.path

        type_ = self.type_.value

        updated_at = self.updated_at.isoformat()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "createdAt": created_at,
                "id": id,
                "isEdited": is_edited,
                "isProgressive": is_progressive,
                "isTransparent": is_transparent,
                "path": path,
                "type": type_,
                "updatedAt": updated_at,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        created_at = datetime.datetime.fromisoformat(d.pop("createdAt"))

        id = UUID(d.pop("id"))

        is_edited = d.pop("isEdited")

        is_progressive = d.pop("isProgressive")

        is_transparent = d.pop("isTransparent")

        path = d.pop("path")

        type_ = AssetFileType(d.pop("type"))

        updated_at = datetime.datetime.fromisoformat(d.pop("updatedAt"))

        asset_file_response_dto = cls(
            created_at=created_at,
            id=id,
            is_edited=is_edited,
            is_progressive=is_progressive,
            is_transparent=is_transparent,
            path=path,
            type_=type_,
            updated_at=updated_at,
        )

        asset_file_response_dto.additional_properties = d
        return asset_file_response_dto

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
