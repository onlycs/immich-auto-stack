from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_order import AssetOrder

T = TypeVar("T", bound="SyncAlbumV3")


@_attrs_define
class SyncAlbumV3:
    """
    Attributes:
        created_at (datetime.datetime): Created at Example: 2024-01-01T00:00:00.000Z.
        description (str): Album description
        id (UUID): Album ID
        is_activity_enabled (bool): Is activity enabled
        is_pinned (bool): Is album pinned
        name (str): Album name
        order (AssetOrder): Asset sort order
        thumbnail_asset_id (None | str): Thumbnail asset ID
        updated_at (datetime.datetime): Updated at Example: 2024-01-01T00:00:00.000Z.
    """

    created_at: datetime.datetime
    description: str
    id: UUID
    is_activity_enabled: bool
    is_pinned: bool
    name: str
    order: AssetOrder
    thumbnail_asset_id: None | str
    updated_at: datetime.datetime
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        created_at = self.created_at.isoformat()

        description = self.description

        id = str(self.id)

        is_activity_enabled = self.is_activity_enabled

        is_pinned = self.is_pinned

        name = self.name

        order = self.order.value

        thumbnail_asset_id: None | str
        thumbnail_asset_id = self.thumbnail_asset_id

        updated_at = self.updated_at.isoformat()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "createdAt": created_at,
                "description": description,
                "id": id,
                "isActivityEnabled": is_activity_enabled,
                "isPinned": is_pinned,
                "name": name,
                "order": order,
                "thumbnailAssetId": thumbnail_asset_id,
                "updatedAt": updated_at,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        created_at = datetime.datetime.fromisoformat(d.pop("createdAt"))

        description = d.pop("description")

        id = UUID(d.pop("id"))

        is_activity_enabled = d.pop("isActivityEnabled")

        is_pinned = d.pop("isPinned")

        name = d.pop("name")

        order = AssetOrder(d.pop("order"))

        def _parse_thumbnail_asset_id(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        thumbnail_asset_id = _parse_thumbnail_asset_id(d.pop("thumbnailAssetId"))

        updated_at = datetime.datetime.fromisoformat(d.pop("updatedAt"))

        sync_album_v3 = cls(
            created_at=created_at,
            description=description,
            id=id,
            is_activity_enabled=is_activity_enabled,
            is_pinned=is_pinned,
            name=name,
            order=order,
            thumbnail_asset_id=thumbnail_asset_id,
            updated_at=updated_at,
        )

        sync_album_v3.additional_properties = d
        return sync_album_v3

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
