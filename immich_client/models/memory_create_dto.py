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
    from ..models.memory_data_dto import MemoryDataDto


T = TypeVar("T", bound="MemoryCreateDto")


@_attrs_define
class MemoryCreateDto:
    """
    Attributes:
        data (MemoryDataDto):
        memory_at (datetime.datetime): Memory date Example: 2024-01-01T00:00:00.000Z.
        type_ (MemoryType): Memory type
        asset_ids (list[UUID] | Unset): Asset IDs to associate with memory
        hide_at (datetime.datetime | Unset): Date when memory should be hidden Example: 2024-01-01T00:00:00.000Z.
        is_saved (bool | Unset): Is memory saved
        seen_at (datetime.datetime | Unset): Date when memory was seen Example: 2024-01-01T00:00:00.000Z.
        show_at (datetime.datetime | Unset): Date when memory should be shown Example: 2024-01-01T00:00:00.000Z.
    """

    data: MemoryDataDto
    memory_at: datetime.datetime
    type_: MemoryType
    asset_ids: list[UUID] | Unset = UNSET
    hide_at: datetime.datetime | Unset = UNSET
    is_saved: bool | Unset = UNSET
    seen_at: datetime.datetime | Unset = UNSET
    show_at: datetime.datetime | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = self.data.to_dict()

        memory_at = self.memory_at.isoformat()

        type_ = self.type_.value

        asset_ids: list[str] | Unset = UNSET
        if not isinstance(self.asset_ids, Unset):
            asset_ids = []
            for asset_ids_item_data in self.asset_ids:
                asset_ids_item = str(asset_ids_item_data)
                asset_ids.append(asset_ids_item)

        hide_at: str | Unset = UNSET
        if not isinstance(self.hide_at, Unset):
            hide_at = self.hide_at.isoformat()

        is_saved = self.is_saved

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
                "data": data,
                "memoryAt": memory_at,
                "type": type_,
            }
        )
        if asset_ids is not UNSET:
            field_dict["assetIds"] = asset_ids
        if hide_at is not UNSET:
            field_dict["hideAt"] = hide_at
        if is_saved is not UNSET:
            field_dict["isSaved"] = is_saved
        if seen_at is not UNSET:
            field_dict["seenAt"] = seen_at
        if show_at is not UNSET:
            field_dict["showAt"] = show_at

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_data_dto import MemoryDataDto  # noqa: PLC0415

        d = dict(src_dict)
        data = MemoryDataDto.from_dict(d.pop("data"))

        memory_at = datetime.datetime.fromisoformat(d.pop("memoryAt"))

        type_ = MemoryType(d.pop("type"))

        _asset_ids = d.pop("assetIds", UNSET)
        asset_ids: list[UUID] | Unset = UNSET
        if _asset_ids is not UNSET:
            asset_ids = []
            for asset_ids_item_data in _asset_ids:
                asset_ids_item = UUID(asset_ids_item_data)

                asset_ids.append(asset_ids_item)

        _hide_at = d.pop("hideAt", UNSET)
        hide_at: datetime.datetime | Unset
        if isinstance(_hide_at, Unset):
            hide_at = UNSET
        else:
            hide_at = datetime.datetime.fromisoformat(_hide_at)

        is_saved = d.pop("isSaved", UNSET)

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

        memory_create_dto = cls(
            data=data,
            memory_at=memory_at,
            type_=type_,
            asset_ids=asset_ids,
            hide_at=hide_at,
            is_saved=is_saved,
            seen_at=seen_at,
            show_at=show_at,
        )

        memory_create_dto.additional_properties = d
        return memory_create_dto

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
