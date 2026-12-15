from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="AdminConfigIntegrityChecksumJobDto")


@_attrs_define
class AdminConfigIntegrityChecksumJobDto:
    """Integrity checksum job config

    Attributes:
        cron_expression (str): Cron expression for when the integrity check should run
        enabled (bool): Enabled
        percentage_limit (float): Percentage limit of the integrity checksum job
        time_limit (int): How long the integrity checksum job may run for
    """

    cron_expression: str
    enabled: bool
    percentage_limit: float
    time_limit: int
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        cron_expression = self.cron_expression

        enabled = self.enabled

        percentage_limit = self.percentage_limit

        time_limit = self.time_limit

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "cronExpression": cron_expression,
                "enabled": enabled,
                "percentageLimit": percentage_limit,
                "timeLimit": time_limit,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        cron_expression = d.pop("cronExpression")

        enabled = d.pop("enabled")

        percentage_limit = d.pop("percentageLimit")

        time_limit = d.pop("timeLimit")

        admin_config_integrity_checksum_job_dto = cls(
            cron_expression=cron_expression,
            enabled=enabled,
            percentage_limit=percentage_limit,
            time_limit=time_limit,
        )

        admin_config_integrity_checksum_job_dto.additional_properties = d
        return admin_config_integrity_checksum_job_dto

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
