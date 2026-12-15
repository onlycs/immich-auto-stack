from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_trigger import WorkflowTrigger
from ..models.workflow_type import WorkflowType

T = TypeVar("T", bound="WorkflowTriggerResponseDto")


@_attrs_define
class WorkflowTriggerResponseDto:
    """
    Attributes:
        trigger (WorkflowTrigger): Plugin trigger type
        types (list[WorkflowType]): Workflow types
    """

    trigger: WorkflowTrigger
    types: list[WorkflowType]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        trigger = self.trigger.value

        types = []
        for types_item_data in self.types:
            types_item = types_item_data.value
            types.append(types_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "trigger": trigger,
                "types": types,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        trigger = WorkflowTrigger(d.pop("trigger"))

        types = []
        _types = d.pop("types")
        for types_item_data in _types:
            types_item = WorkflowType(types_item_data)

            types.append(types_item)

        workflow_trigger_response_dto = cls(
            trigger=trigger,
            types=types,
        )

        workflow_trigger_response_dto.additional_properties = d
        return workflow_trigger_response_dto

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
