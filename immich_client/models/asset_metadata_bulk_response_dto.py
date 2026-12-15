from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.asset_metadata_bulk_response_dto_value import AssetMetadataBulkResponseDtoValue


T = TypeVar("T", bound="AssetMetadataBulkResponseDto")


@_attrs_define
class AssetMetadataBulkResponseDto:
    """
    Attributes:
        asset_id (UUID): Asset ID
        key (str): Metadata key
        updated_at (datetime.datetime): Last update date Example: 2024-01-01T00:00:00.000Z.
        value (AssetMetadataBulkResponseDtoValue): Metadata value (object)
    """

    asset_id: UUID
    key: str
    updated_at: datetime.datetime
    value: AssetMetadataBulkResponseDtoValue
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        asset_id = str(self.asset_id)

        key = self.key

        updated_at = self.updated_at.isoformat()

        value = self.value.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assetId": asset_id,
                "key": key,
                "updatedAt": updated_at,
                "value": value,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.asset_metadata_bulk_response_dto_value import AssetMetadataBulkResponseDtoValue  # noqa: PLC0415

        d = dict(src_dict)
        asset_id = UUID(d.pop("assetId"))

        key = d.pop("key")

        updated_at = datetime.datetime.fromisoformat(d.pop("updatedAt"))

        value = AssetMetadataBulkResponseDtoValue.from_dict(d.pop("value"))

        asset_metadata_bulk_response_dto = cls(
            asset_id=asset_id,
            key=key,
            updated_at=updated_at,
            value=value,
        )

        asset_metadata_bulk_response_dto.additional_properties = d
        return asset_metadata_bulk_response_dto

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
