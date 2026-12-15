from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_trigger import WorkflowTrigger

if TYPE_CHECKING:
    from ..models.plugin_template_step_response_dto import PluginTemplateStepResponseDto


T = TypeVar("T", bound="PluginTemplateResponseDto")


@_attrs_define
class PluginTemplateResponseDto:
    """
    Attributes:
        description (str): Template description
        key (str): Template key (unique across all templates)
        steps (list[PluginTemplateStepResponseDto]): Workflow steps
        title (str): Template title
        trigger (WorkflowTrigger): Plugin trigger type
        ui_hints (list[str]): Ui hints, for example "smart-album"
    """

    description: str
    key: str
    steps: list[PluginTemplateStepResponseDto]
    title: str
    trigger: WorkflowTrigger
    ui_hints: list[str]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        description = self.description

        key = self.key

        steps = []
        for steps_item_data in self.steps:
            steps_item = steps_item_data.to_dict()
            steps.append(steps_item)

        title = self.title

        trigger = self.trigger.value

        ui_hints = self.ui_hints

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "description": description,
                "key": key,
                "steps": steps,
                "title": title,
                "trigger": trigger,
                "uiHints": ui_hints,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.plugin_template_step_response_dto import PluginTemplateStepResponseDto  # noqa: PLC0415

        d = dict(src_dict)
        description = d.pop("description")

        key = d.pop("key")

        steps = []
        _steps = d.pop("steps")
        for steps_item_data in _steps:
            steps_item = PluginTemplateStepResponseDto.from_dict(steps_item_data)

            steps.append(steps_item)

        title = d.pop("title")

        trigger = WorkflowTrigger(d.pop("trigger"))

        ui_hints = cast(list[str], d.pop("uiHints"))

        plugin_template_response_dto = cls(
            description=description,
            key=key,
            steps=steps,
            title=title,
            trigger=trigger,
            ui_hints=ui_hints,
        )

        plugin_template_response_dto.additional_properties = d
        return plugin_template_response_dto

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
