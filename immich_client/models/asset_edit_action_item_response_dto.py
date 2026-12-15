from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_edit_action import AssetEditAction

if TYPE_CHECKING:
    from ..models.crop_parameters import CropParameters
    from ..models.mirror_parameters import MirrorParameters
    from ..models.rotate_parameters import RotateParameters


T = TypeVar("T", bound="AssetEditActionItemResponseDto")


@_attrs_define
class AssetEditActionItemResponseDto:
    """
    Attributes:
        action (AssetEditAction): Type of edit action to perform
        id (UUID): Asset edit ID
        parameters (CropParameters | MirrorParameters | RotateParameters): List of edit actions to apply (crop, rotate,
            or mirror)
    """

    action: AssetEditAction
    id: UUID
    parameters: CropParameters | MirrorParameters | RotateParameters
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.crop_parameters import CropParameters  # noqa: PLC0415
        from ..models.rotate_parameters import RotateParameters  # noqa: PLC0415

        action = self.action.value

        id = str(self.id)

        parameters: dict[str, Any]
        if isinstance(self.parameters, CropParameters):
            parameters = self.parameters.to_dict()
        elif isinstance(self.parameters, RotateParameters):
            parameters = self.parameters.to_dict()
        else:
            parameters = self.parameters.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "action": action,
                "id": id,
                "parameters": parameters,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.crop_parameters import CropParameters  # noqa: PLC0415
        from ..models.mirror_parameters import MirrorParameters  # noqa: PLC0415
        from ..models.rotate_parameters import RotateParameters  # noqa: PLC0415

        d = dict(src_dict)
        action = AssetEditAction(d.pop("action"))

        id = UUID(d.pop("id"))

        def _parse_parameters(data: object) -> CropParameters | MirrorParameters | RotateParameters:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                parameters_type_0 = CropParameters.from_dict(data)

                return parameters_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                parameters_type_1 = RotateParameters.from_dict(data)

                return parameters_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            parameters_type_2 = MirrorParameters.from_dict(data)

            return parameters_type_2

        parameters = _parse_parameters(d.pop("parameters"))

        asset_edit_action_item_response_dto = cls(
            action=action,
            id=id,
            parameters=parameters,
        )

        asset_edit_action_item_response_dto.additional_properties = d
        return asset_edit_action_item_response_dto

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
