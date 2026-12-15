from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="SyncAssetOcrDeleteV1")


@_attrs_define
class SyncAssetOcrDeleteV1:
    """
    Attributes:
        asset_id (str): Original asset ID of the deleted OCR entry
        deleted_at (datetime.datetime): Timestamp when the OCR entry was deleted Example: 2024-01-01T00:00:00.000Z.
        id (str): Audit row ID of the deleted OCR entry
    """

    asset_id: str
    deleted_at: datetime.datetime
    id: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        asset_id = self.asset_id

        deleted_at = self.deleted_at.isoformat()

        id = self.id

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assetId": asset_id,
                "deletedAt": deleted_at,
                "id": id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        asset_id = d.pop("assetId")

        deleted_at = datetime.datetime.fromisoformat(d.pop("deletedAt"))

        id = d.pop("id")

        sync_asset_ocr_delete_v1 = cls(
            asset_id=asset_id,
            deleted_at=deleted_at,
            id=id,
        )

        sync_asset_ocr_delete_v1.additional_properties = d
        return sync_asset_ocr_delete_v1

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
