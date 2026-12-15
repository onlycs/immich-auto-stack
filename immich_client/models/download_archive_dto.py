from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="DownloadArchiveDto")


@_attrs_define
class DownloadArchiveDto:
    """
    Attributes:
        asset_ids (list[UUID]): Asset IDs
        archive_name (str | Unset): The name of the archive to download, without extension
        edited (bool | Unset): Download edited asset if available
    """

    asset_ids: list[UUID]
    archive_name: str | Unset = UNSET
    edited: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        asset_ids = []
        for asset_ids_item_data in self.asset_ids:
            asset_ids_item = str(asset_ids_item_data)
            asset_ids.append(asset_ids_item)

        archive_name = self.archive_name

        edited = self.edited

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assetIds": asset_ids,
            }
        )
        if archive_name is not UNSET:
            field_dict["archiveName"] = archive_name
        if edited is not UNSET:
            field_dict["edited"] = edited

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        asset_ids = []
        _asset_ids = d.pop("assetIds")
        for asset_ids_item_data in _asset_ids:
            asset_ids_item = UUID(asset_ids_item_data)

            asset_ids.append(asset_ids_item)

        archive_name = d.pop("archiveName", UNSET)

        edited = d.pop("edited", UNSET)

        download_archive_dto = cls(
            asset_ids=asset_ids,
            archive_name=archive_name,
            edited=edited,
        )

        download_archive_dto.additional_properties = d
        return download_archive_dto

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
