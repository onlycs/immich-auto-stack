from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="AdminConfigUploadDto")


@_attrs_define
class AdminConfigUploadDto:
    """
    Attributes:
        max_age (int): Lifetime of an incomplete upload in seconds
        max_append_size (int | None): Maximum content size of a single upload request in bytes
        max_size (int | None): Maximum upload size in bytes
        min_append_size (int | None): Minimum content size of a single upload request in bytes
        min_size (int): Minimum size in bytes of an upload that is not sent in one request
    """

    max_age: int
    max_append_size: int | None
    max_size: int | None
    min_append_size: int | None
    min_size: int
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        max_age = self.max_age

        max_append_size: int | None
        max_append_size = self.max_append_size

        max_size: int | None
        max_size = self.max_size

        min_append_size: int | None
        min_append_size = self.min_append_size

        min_size = self.min_size

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "maxAge": max_age,
                "maxAppendSize": max_append_size,
                "maxSize": max_size,
                "minAppendSize": min_append_size,
                "minSize": min_size,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        max_age = d.pop("maxAge")

        def _parse_max_append_size(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        max_append_size = _parse_max_append_size(d.pop("maxAppendSize"))

        def _parse_max_size(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        max_size = _parse_max_size(d.pop("maxSize"))

        def _parse_min_append_size(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        min_append_size = _parse_min_append_size(d.pop("minAppendSize"))

        min_size = d.pop("minSize")

        admin_config_upload_dto = cls(
            max_age=max_age,
            max_append_size=max_append_size,
            max_size=max_size,
            min_append_size=min_append_size,
            min_size=min_size,
        )

        admin_config_upload_dto.additional_properties = d
        return admin_config_upload_dto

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
