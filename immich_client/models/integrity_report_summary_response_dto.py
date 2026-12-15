from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="IntegrityReportSummaryResponseDto")


@_attrs_define
class IntegrityReportSummaryResponseDto:
    """
    Attributes:
        checksum_mismatch (int):
        missing_file (int):
        untracked_file (int):
    """

    checksum_mismatch: int
    missing_file: int
    untracked_file: int
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        checksum_mismatch = self.checksum_mismatch

        missing_file = self.missing_file

        untracked_file = self.untracked_file

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "checksum_mismatch": checksum_mismatch,
                "missing_file": missing_file,
                "untracked_file": untracked_file,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        checksum_mismatch = d.pop("checksum_mismatch")

        missing_file = d.pop("missing_file")

        untracked_file = d.pop("untracked_file")

        integrity_report_summary_response_dto = cls(
            checksum_mismatch=checksum_mismatch,
            missing_file=missing_file,
            untracked_file=untracked_file,
        )

        integrity_report_summary_response_dto.additional_properties = d
        return integrity_report_summary_response_dto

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
