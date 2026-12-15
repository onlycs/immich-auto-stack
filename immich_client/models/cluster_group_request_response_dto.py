from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="ClusterGroupRequestResponseDto")


@_attrs_define
class ClusterGroupRequestResponseDto:
    """
    Attributes:
        cluster_group_id (UUID): Cluster group the user is invited to join
        created_at (datetime.datetime): Creation date Example: 2024-01-01T00:00:00.000Z.
        id (UUID): Request ID
        user_id (UUID): User the request was created for
    """

    cluster_group_id: UUID
    created_at: datetime.datetime
    id: UUID
    user_id: UUID
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        cluster_group_id = str(self.cluster_group_id)

        created_at = self.created_at.isoformat()

        id = str(self.id)

        user_id = str(self.user_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "clusterGroupId": cluster_group_id,
                "createdAt": created_at,
                "id": id,
                "userId": user_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        cluster_group_id = UUID(d.pop("clusterGroupId"))

        created_at = datetime.datetime.fromisoformat(d.pop("createdAt"))

        id = UUID(d.pop("id"))

        user_id = UUID(d.pop("userId"))

        cluster_group_request_response_dto = cls(
            cluster_group_id=cluster_group_id,
            created_at=created_at,
            id=id,
            user_id=user_id,
        )

        cluster_group_request_response_dto.additional_properties = d
        return cluster_group_request_response_dto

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
