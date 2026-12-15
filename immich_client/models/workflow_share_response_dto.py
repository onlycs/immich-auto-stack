from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_trigger import WorkflowTrigger

if TYPE_CHECKING:
    from ..models.workflow_share_step_dto import WorkflowShareStepDto


T = TypeVar("T", bound="WorkflowShareResponseDto")


@_attrs_define
class WorkflowShareResponseDto:
    """
    Attributes:
        description (None | str): Workflow description
        name (None | str): Workflow name
        steps (list[WorkflowShareStepDto]): Workflow steps
        trigger (WorkflowTrigger): Plugin trigger type
    """

    description: None | str
    name: None | str
    steps: list[WorkflowShareStepDto]
    trigger: WorkflowTrigger
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        description: None | str
        description = self.description

        name: None | str
        name = self.name

        steps = []
        for steps_item_data in self.steps:
            steps_item = steps_item_data.to_dict()
            steps.append(steps_item)

        trigger = self.trigger.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "description": description,
                "name": name,
                "steps": steps,
                "trigger": trigger,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.workflow_share_step_dto import WorkflowShareStepDto  # noqa: PLC0415

        d = dict(src_dict)

        def _parse_description(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        description = _parse_description(d.pop("description"))

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        steps = []
        _steps = d.pop("steps")
        for steps_item_data in _steps:
            steps_item = WorkflowShareStepDto.from_dict(steps_item_data)

            steps.append(steps_item)

        trigger = WorkflowTrigger(d.pop("trigger"))

        workflow_share_response_dto = cls(
            description=description,
            name=name,
            steps=steps,
            trigger=trigger,
        )

        workflow_share_response_dto.additional_properties = d
        return workflow_share_response_dto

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
