from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="SyncPartnerV1")


@_attrs_define
class SyncPartnerV1:
    """
    Attributes:
        in_timeline (bool): In timeline
        shared_by_id (UUID): Shared by ID
        shared_with_id (UUID): Shared with ID
    """

    in_timeline: bool
    shared_by_id: UUID
    shared_with_id: UUID
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        in_timeline = self.in_timeline

        shared_by_id = str(self.shared_by_id)

        shared_with_id = str(self.shared_with_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "inTimeline": in_timeline,
                "sharedById": shared_by_id,
                "sharedWithId": shared_with_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        in_timeline = d.pop("inTimeline")

        shared_by_id = UUID(d.pop("sharedById"))

        shared_with_id = UUID(d.pop("sharedWithId"))

        sync_partner_v1 = cls(
            in_timeline=in_timeline,
            shared_by_id=shared_by_id,
            shared_with_id=shared_with_id,
        )

        sync_partner_v1.additional_properties = d
        return sync_partner_v1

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
