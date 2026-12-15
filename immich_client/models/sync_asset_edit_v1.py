from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_edit_action import AssetEditAction

if TYPE_CHECKING:
    from ..models.sync_asset_edit_v1_parameters import SyncAssetEditV1Parameters


T = TypeVar("T", bound="SyncAssetEditV1")


@_attrs_define
class SyncAssetEditV1:
    """
    Attributes:
        action (AssetEditAction): Type of edit action to perform
        asset_id (UUID): Asset ID
        id (UUID): Edit ID
        parameters (SyncAssetEditV1Parameters): Edit parameters
        sequence (int): Edit sequence
    """

    action: AssetEditAction
    asset_id: UUID
    id: UUID
    parameters: SyncAssetEditV1Parameters
    sequence: int
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        action = self.action.value

        asset_id = str(self.asset_id)

        id = str(self.id)

        parameters = self.parameters.to_dict()

        sequence = self.sequence

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "action": action,
                "assetId": asset_id,
                "id": id,
                "parameters": parameters,
                "sequence": sequence,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.sync_asset_edit_v1_parameters import SyncAssetEditV1Parameters  # noqa: PLC0415

        d = dict(src_dict)
        action = AssetEditAction(d.pop("action"))

        asset_id = UUID(d.pop("assetId"))

        id = UUID(d.pop("id"))

        parameters = SyncAssetEditV1Parameters.from_dict(d.pop("parameters"))

        sequence = d.pop("sequence")

        sync_asset_edit_v1 = cls(
            action=action,
            asset_id=asset_id,
            id=id,
            parameters=parameters,
            sequence=sequence,
        )

        sync_asset_edit_v1.additional_properties = d
        return sync_asset_edit_v1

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
