from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_order import AssetOrder
from ..types import UNSET, Unset

T = TypeVar("T", bound="UpdateAlbumDto")


@_attrs_define
class UpdateAlbumDto:
    """
    Attributes:
        album_name (str | Unset): Album name
        album_thumbnail_asset_id (UUID | Unset): Album thumbnail asset ID
        description (None | str | Unset): Album description
        is_activity_enabled (bool | Unset): Enable activity feed
        is_pinned (bool | Unset): Is album pinned
        order (AssetOrder | Unset): Asset sort order
    """

    album_name: str | Unset = UNSET
    album_thumbnail_asset_id: UUID | Unset = UNSET
    description: None | str | Unset = UNSET
    is_activity_enabled: bool | Unset = UNSET
    is_pinned: bool | Unset = UNSET
    order: AssetOrder | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        album_name = self.album_name

        album_thumbnail_asset_id: str | Unset = UNSET
        if not isinstance(self.album_thumbnail_asset_id, Unset):
            album_thumbnail_asset_id = str(self.album_thumbnail_asset_id)

        description: None | str | Unset
        if isinstance(self.description, Unset):
            description = UNSET
        else:
            description = self.description

        is_activity_enabled = self.is_activity_enabled

        is_pinned = self.is_pinned

        order: str | Unset = UNSET
        if not isinstance(self.order, Unset):
            order = self.order.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if album_name is not UNSET:
            field_dict["albumName"] = album_name
        if album_thumbnail_asset_id is not UNSET:
            field_dict["albumThumbnailAssetId"] = album_thumbnail_asset_id
        if description is not UNSET:
            field_dict["description"] = description
        if is_activity_enabled is not UNSET:
            field_dict["isActivityEnabled"] = is_activity_enabled
        if is_pinned is not UNSET:
            field_dict["isPinned"] = is_pinned
        if order is not UNSET:
            field_dict["order"] = order

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        album_name = d.pop("albumName", UNSET)

        _album_thumbnail_asset_id = d.pop("albumThumbnailAssetId", UNSET)
        album_thumbnail_asset_id: UUID | Unset
        if isinstance(_album_thumbnail_asset_id, Unset):
            album_thumbnail_asset_id = UNSET
        else:
            album_thumbnail_asset_id = UUID(_album_thumbnail_asset_id)

        def _parse_description(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        description = _parse_description(d.pop("description", UNSET))

        is_activity_enabled = d.pop("isActivityEnabled", UNSET)

        is_pinned = d.pop("isPinned", UNSET)

        _order = d.pop("order", UNSET)
        order: AssetOrder | Unset
        if isinstance(_order, Unset):
            order = UNSET
        else:
            order = AssetOrder(_order)

        update_album_dto = cls(
            album_name=album_name,
            album_thumbnail_asset_id=album_thumbnail_asset_id,
            description=description,
            is_activity_enabled=is_activity_enabled,
            is_pinned=is_pinned,
            order=order,
        )

        update_album_dto.additional_properties = d
        return update_album_dto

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
