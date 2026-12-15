from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.workflow_share_step_dto_config_type_0 import WorkflowShareStepDtoConfigType0


T = TypeVar("T", bound="WorkflowShareStepDto")


@_attrs_define
class WorkflowShareStepDto:
    """
    Attributes:
        config (None | WorkflowShareStepDtoConfigType0): Step configuration
        method (str): Step plugin method
        enabled (bool | Unset): Step is enabled
    """

    config: None | WorkflowShareStepDtoConfigType0
    method: str
    enabled: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.workflow_share_step_dto_config_type_0 import WorkflowShareStepDtoConfigType0  # noqa: PLC0415

        config: dict[str, Any] | None
        if isinstance(self.config, WorkflowShareStepDtoConfigType0):
            config = self.config.to_dict()
        else:
            config = self.config

        method = self.method

        enabled = self.enabled

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "config": config,
                "method": method,
            }
        )
        if enabled is not UNSET:
            field_dict["enabled"] = enabled

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.workflow_share_step_dto_config_type_0 import WorkflowShareStepDtoConfigType0  # noqa: PLC0415

        d = dict(src_dict)

        def _parse_config(data: object) -> None | WorkflowShareStepDtoConfigType0:
            if data is None:
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                config_type_0 = WorkflowShareStepDtoConfigType0.from_dict(data)

                return config_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(None | WorkflowShareStepDtoConfigType0, data)

        config = _parse_config(d.pop("config"))

        method = d.pop("method")

        enabled = d.pop("enabled", UNSET)

        workflow_share_step_dto = cls(
            config=config,
            method=method,
            enabled=enabled,
        )

        workflow_share_step_dto.additional_properties = d
        return workflow_share_step_dto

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
