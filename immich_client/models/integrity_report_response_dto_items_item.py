from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.integrity_report import IntegrityReport

T = TypeVar("T", bound="IntegrityReportResponseDtoItemsItem")


@_attrs_define
class IntegrityReportResponseDtoItemsItem:
    """
    Attributes:
        id (UUID): Integrity report item id
        path (str): Integrity report item path
        type_ (IntegrityReport): Integrity report type
    """

    id: UUID
    path: str
    type_: IntegrityReport
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        id = str(self.id)

        path = self.path

        type_ = self.type_.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "id": id,
                "path": path,
                "type": type_,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        id = UUID(d.pop("id"))

        path = d.pop("path")

        type_ = IntegrityReport(d.pop("type"))

        integrity_report_response_dto_items_item = cls(
            id=id,
            path=path,
            type_=type_,
        )

        integrity_report_response_dto_items_item.additional_properties = d
        return integrity_report_response_dto_items_item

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
