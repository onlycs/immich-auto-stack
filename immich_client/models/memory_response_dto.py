from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.memory_type import MemoryType
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.asset_response_dto import AssetResponseDto
    from ..models.memory_data_dto import MemoryDataDto


T = TypeVar("T", bound="MemoryResponseDto")


@_attrs_define
class MemoryResponseDto:
    """
    Attributes:
        assets (list[AssetResponseDto]):
        created_at (datetime.datetime): Creation date Example: 2024-01-01T00:00:00.000Z.
        data (MemoryDataDto):
        id (UUID): Memory ID
        is_saved (bool): Is memory saved
        memory_at (datetime.datetime): Memory date Example: 2024-01-01T00:00:00.000Z.
        owner_id (UUID): Owner user ID
        type_ (MemoryType): Memory type
        updated_at (datetime.datetime): Last update date Example: 2024-01-01T00:00:00.000Z.
        deleted_at (datetime.datetime | Unset): Deletion date Example: 2024-01-01T00:00:00.000Z.
        hide_at (datetime.datetime | Unset): Date when memory should be hidden Example: 2024-01-01T00:00:00.000Z.
        seen_at (datetime.datetime | Unset): Date when memory was seen Example: 2024-01-01T00:00:00.000Z.
        show_at (datetime.datetime | Unset): Date when memory should be shown Example: 2024-01-01T00:00:00.000Z.
    """

    assets: list[AssetResponseDto]
    created_at: datetime.datetime
    data: MemoryDataDto
    id: UUID
    is_saved: bool
    memory_at: datetime.datetime
    owner_id: UUID
    type_: MemoryType
    updated_at: datetime.datetime
    deleted_at: datetime.datetime | Unset = UNSET
    hide_at: datetime.datetime | Unset = UNSET
    seen_at: datetime.datetime | Unset = UNSET
    show_at: datetime.datetime | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        assets = []
        for assets_item_data in self.assets:
            assets_item = assets_item_data.to_dict()
            assets.append(assets_item)

        created_at = self.created_at.isoformat()

        data = self.data.to_dict()

        id = str(self.id)

        is_saved = self.is_saved

        memory_at = self.memory_at.isoformat()

        owner_id = str(self.owner_id)

        type_ = self.type_.value

        updated_at = self.updated_at.isoformat()

        deleted_at: str | Unset = UNSET
        if not isinstance(self.deleted_at, Unset):
            deleted_at = self.deleted_at.isoformat()

        hide_at: str | Unset = UNSET
        if not isinstance(self.hide_at, Unset):
            hide_at = self.hide_at.isoformat()

        seen_at: str | Unset = UNSET
        if not isinstance(self.seen_at, Unset):
            seen_at = self.seen_at.isoformat()

        show_at: str | Unset = UNSET
        if not isinstance(self.show_at, Unset):
            show_at = self.show_at.isoformat()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assets": assets,
                "createdAt": created_at,
                "data": data,
                "id": id,
                "isSaved": is_saved,
                "memoryAt": memory_at,
                "ownerId": owner_id,
                "type": type_,
                "updatedAt": updated_at,
            }
        )
        if deleted_at is not UNSET:
            field_dict["deletedAt"] = deleted_at
        if hide_at is not UNSET:
            field_dict["hideAt"] = hide_at
        if seen_at is not UNSET:
            field_dict["seenAt"] = seen_at
        if show_at is not UNSET:
            field_dict["showAt"] = show_at

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.asset_response_dto import AssetResponseDto  # noqa: PLC0415
        from ..models.memory_data_dto import MemoryDataDto  # noqa: PLC0415

        d = dict(src_dict)
        assets = []
        _assets = d.pop("assets")
        for assets_item_data in _assets:
            assets_item = AssetResponseDto.from_dict(assets_item_data)

            assets.append(assets_item)

        created_at = datetime.datetime.fromisoformat(d.pop("createdAt"))

        data = MemoryDataDto.from_dict(d.pop("data"))

        id = UUID(d.pop("id"))

        is_saved = d.pop("isSaved")

        memory_at = datetime.datetime.fromisoformat(d.pop("memoryAt"))

        owner_id = UUID(d.pop("ownerId"))

        type_ = MemoryType(d.pop("type"))

        updated_at = datetime.datetime.fromisoformat(d.pop("updatedAt"))

        _deleted_at = d.pop("deletedAt", UNSET)
        deleted_at: datetime.datetime | Unset
        if isinstance(_deleted_at, Unset):
            deleted_at = UNSET
        else:
            deleted_at = datetime.datetime.fromisoformat(_deleted_at)

        _hide_at = d.pop("hideAt", UNSET)
        hide_at: datetime.datetime | Unset
        if isinstance(_hide_at, Unset):
            hide_at = UNSET
        else:
            hide_at = datetime.datetime.fromisoformat(_hide_at)

        _seen_at = d.pop("seenAt", UNSET)
        seen_at: datetime.datetime | Unset
        if isinstance(_seen_at, Unset):
            seen_at = UNSET
        else:
            seen_at = datetime.datetime.fromisoformat(_seen_at)

        _show_at = d.pop("showAt", UNSET)
        show_at: datetime.datetime | Unset
        if isinstance(_show_at, Unset):
            show_at = UNSET
        else:
            show_at = datetime.datetime.fromisoformat(_show_at)

        memory_response_dto = cls(
            assets=assets,
            created_at=created_at,
            data=data,
            id=id,
            is_saved=is_saved,
            memory_at=memory_at,
            owner_id=owner_id,
            type_=type_,
            updated_at=updated_at,
            deleted_at=deleted_at,
            hide_at=hide_at,
            seen_at=seen_at,
            show_at=show_at,
        )

        memory_response_dto.additional_properties = d
        return memory_response_dto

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
