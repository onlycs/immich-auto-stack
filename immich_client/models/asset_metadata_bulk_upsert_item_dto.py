from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.asset_metadata_bulk_upsert_item_dto_value import AssetMetadataBulkUpsertItemDtoValue


T = TypeVar("T", bound="AssetMetadataBulkUpsertItemDto")


@_attrs_define
class AssetMetadataBulkUpsertItemDto:
    """
    Attributes:
        asset_id (UUID): Asset ID
        key (str): Metadata key
        value (AssetMetadataBulkUpsertItemDtoValue): Metadata value (object)
    """

    asset_id: UUID
    key: str
    value: AssetMetadataBulkUpsertItemDtoValue
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        asset_id = str(self.asset_id)

        key = self.key

        value = self.value.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assetId": asset_id,
                "key": key,
                "value": value,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.asset_metadata_bulk_upsert_item_dto_value import AssetMetadataBulkUpsertItemDtoValue  # noqa: PLC0415

        d = dict(src_dict)
        asset_id = UUID(d.pop("assetId"))

        key = d.pop("key")

        value = AssetMetadataBulkUpsertItemDtoValue.from_dict(d.pop("value"))

        asset_metadata_bulk_upsert_item_dto = cls(
            asset_id=asset_id,
            key=key,
            value=value,
        )

        asset_metadata_bulk_upsert_item_dto.additional_properties = d
        return asset_metadata_bulk_upsert_item_dto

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
