from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.workflow_result import WorkflowResult
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.workflow_log_entry_dto_last_step import WorkflowLogEntryDtoLastStep


T = TypeVar("T", bound="WorkflowLogEntryDto")


@_attrs_define
class WorkflowLogEntryDto:
    """
    Attributes:
        at (datetime.datetime): Workflow run date/time Example: 2024-01-01T00:00:00.000Z.
        id (UUID): Workflow log entry ID
        result (WorkflowResult): Workflow run result
        last_step (WorkflowLogEntryDtoLastStep | Unset): Last step ran, if the workflow ended early
        trigger_data_id (UUID | Unset): Workflow trigger data ID
    """

    at: datetime.datetime
    id: UUID
    result: WorkflowResult
    last_step: WorkflowLogEntryDtoLastStep | Unset = UNSET
    trigger_data_id: UUID | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        at = self.at.isoformat()

        id = str(self.id)

        result = self.result.value

        last_step: dict[str, Any] | Unset = UNSET
        if not isinstance(self.last_step, Unset):
            last_step = self.last_step.to_dict()

        trigger_data_id: str | Unset = UNSET
        if not isinstance(self.trigger_data_id, Unset):
            trigger_data_id = str(self.trigger_data_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "at": at,
                "id": id,
                "result": result,
            }
        )
        if last_step is not UNSET:
            field_dict["lastStep"] = last_step
        if trigger_data_id is not UNSET:
            field_dict["triggerDataId"] = trigger_data_id

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.workflow_log_entry_dto_last_step import WorkflowLogEntryDtoLastStep  # noqa: PLC0415

        d = dict(src_dict)
        at = datetime.datetime.fromisoformat(d.pop("at"))

        id = UUID(d.pop("id"))

        result = WorkflowResult(d.pop("result"))

        _last_step = d.pop("lastStep", UNSET)
        last_step: WorkflowLogEntryDtoLastStep | Unset
        if isinstance(_last_step, Unset):
            last_step = UNSET
        else:
            last_step = WorkflowLogEntryDtoLastStep.from_dict(_last_step)

        _trigger_data_id = d.pop("triggerDataId", UNSET)
        trigger_data_id: UUID | Unset
        if isinstance(_trigger_data_id, Unset):
            trigger_data_id = UNSET
        else:
            trigger_data_id = UUID(_trigger_data_id)

        workflow_log_entry_dto = cls(
            at=at,
            id=id,
            result=result,
            last_step=last_step,
            trigger_data_id=trigger_data_id,
        )

        workflow_log_entry_dto.additional_properties = d
        return workflow_log_entry_dto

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
