from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.asset_edit_action_item_response_dto import AssetEditActionItemResponseDto


T = TypeVar("T", bound="AssetEditsResponseDto")


@_attrs_define
class AssetEditsResponseDto:
    """
    Attributes:
        asset_id (UUID): Asset ID these edits belong to
        edits (list[AssetEditActionItemResponseDto]): List of edit actions applied to the asset
    """

    asset_id: UUID
    edits: list[AssetEditActionItemResponseDto]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        asset_id = str(self.asset_id)

        edits = []
        for edits_item_data in self.edits:
            edits_item = edits_item_data.to_dict()
            edits.append(edits_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assetId": asset_id,
                "edits": edits,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.asset_edit_action_item_response_dto import AssetEditActionItemResponseDto  # noqa: PLC0415

        d = dict(src_dict)
        asset_id = UUID(d.pop("assetId"))

        edits = []
        _edits = d.pop("edits")
        for edits_item_data in _edits:
            edits_item = AssetEditActionItemResponseDto.from_dict(edits_item_data)

            edits.append(edits_item)

        asset_edits_response_dto = cls(
            asset_id=asset_id,
            edits=edits,
        )

        asset_edits_response_dto.additional_properties = d
        return asset_edits_response_dto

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
