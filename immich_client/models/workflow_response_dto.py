from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_trigger import WorkflowTrigger

if TYPE_CHECKING:
    from ..models.workflow_step_dto import WorkflowStepDto


T = TypeVar("T", bound="WorkflowResponseDto")


@_attrs_define
class WorkflowResponseDto:
    """
    Attributes:
        created_at (str): Creation date
        description (None | str): Workflow description
        enabled (bool): Workflow enabled
        id (UUID): Workflow ID
        logging (bool): Workflow logs run results
        name (None | str): Workflow name
        steps (list[WorkflowStepDto]): Workflow steps
        trigger (WorkflowTrigger): Plugin trigger type
        updated_at (str): Update date
    """

    created_at: str
    description: None | str
    enabled: bool
    id: UUID
    logging: bool
    name: None | str
    steps: list[WorkflowStepDto]
    trigger: WorkflowTrigger
    updated_at: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        created_at = self.created_at

        description: None | str
        description = self.description

        enabled = self.enabled

        id = str(self.id)

        logging = self.logging

        name: None | str
        name = self.name

        steps = []
        for steps_item_data in self.steps:
            steps_item = steps_item_data.to_dict()
            steps.append(steps_item)

        trigger = self.trigger.value

        updated_at = self.updated_at

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "createdAt": created_at,
                "description": description,
                "enabled": enabled,
                "id": id,
                "logging": logging,
                "name": name,
                "steps": steps,
                "trigger": trigger,
                "updatedAt": updated_at,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.workflow_step_dto import WorkflowStepDto  # noqa: PLC0415

        d = dict(src_dict)
        created_at = d.pop("createdAt")

        def _parse_description(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        description = _parse_description(d.pop("description"))

        enabled = d.pop("enabled")

        id = UUID(d.pop("id"))

        logging = d.pop("logging")

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        steps = []
        _steps = d.pop("steps")
        for steps_item_data in _steps:
            steps_item = WorkflowStepDto.from_dict(steps_item_data)

            steps.append(steps_item)

        trigger = WorkflowTrigger(d.pop("trigger"))

        updated_at = d.pop("updatedAt")

        workflow_response_dto = cls(
            created_at=created_at,
            description=description,
            enabled=enabled,
            id=id,
            logging=logging,
            name=name,
            steps=steps,
            trigger=trigger,
            updated_at=updated_at,
        )

        workflow_response_dto.additional_properties = d
        return workflow_response_dto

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
