from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_trigger import WorkflowTrigger
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.workflow_step_dto import WorkflowStepDto


T = TypeVar("T", bound="WorkflowUpdateDto")


@_attrs_define
class WorkflowUpdateDto:
    """
    Attributes:
        description (None | str | Unset): Workflow description
        enabled (bool | Unset): Workflow enabled
        logging (bool | Unset): Workflow logs run results
        name (None | str | Unset): Workflow name
        steps (list[WorkflowStepDto] | Unset):
        trigger (WorkflowTrigger | Unset): Plugin trigger type
    """

    description: None | str | Unset = UNSET
    enabled: bool | Unset = UNSET
    logging: bool | Unset = UNSET
    name: None | str | Unset = UNSET
    steps: list[WorkflowStepDto] | Unset = UNSET
    trigger: WorkflowTrigger | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        description: None | str | Unset
        if isinstance(self.description, Unset):
            description = UNSET
        else:
            description = self.description

        enabled = self.enabled

        logging = self.logging

        name: None | str | Unset
        if isinstance(self.name, Unset):
            name = UNSET
        else:
            name = self.name

        steps: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.steps, Unset):
            steps = []
            for steps_item_data in self.steps:
                steps_item = steps_item_data.to_dict()
                steps.append(steps_item)

        trigger: str | Unset = UNSET
        if not isinstance(self.trigger, Unset):
            trigger = self.trigger.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if description is not UNSET:
            field_dict["description"] = description
        if enabled is not UNSET:
            field_dict["enabled"] = enabled
        if logging is not UNSET:
            field_dict["logging"] = logging
        if name is not UNSET:
            field_dict["name"] = name
        if steps is not UNSET:
            field_dict["steps"] = steps
        if trigger is not UNSET:
            field_dict["trigger"] = trigger

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.workflow_step_dto import WorkflowStepDto  # noqa: PLC0415

        d = dict(src_dict)

        def _parse_description(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        description = _parse_description(d.pop("description", UNSET))

        enabled = d.pop("enabled", UNSET)

        logging = d.pop("logging", UNSET)

        def _parse_name(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        name = _parse_name(d.pop("name", UNSET))

        _steps = d.pop("steps", UNSET)
        steps: list[WorkflowStepDto] | Unset = UNSET
        if _steps is not UNSET:
            steps = []
            for steps_item_data in _steps:
                steps_item = WorkflowStepDto.from_dict(steps_item_data)

                steps.append(steps_item)

        _trigger = d.pop("trigger", UNSET)
        trigger: WorkflowTrigger | Unset
        if isinstance(_trigger, Unset):
            trigger = UNSET
        else:
            trigger = WorkflowTrigger(_trigger)

        workflow_update_dto = cls(
            description=description,
            enabled=enabled,
            logging=logging,
            name=name,
            steps=steps,
            trigger=trigger,
        )

        workflow_update_dto.additional_properties = d
        return workflow_update_dto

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
