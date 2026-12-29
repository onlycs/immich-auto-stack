from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.release_type import ReleaseType

if TYPE_CHECKING:
    from ..models.server_version_response_dto import ServerVersionResponseDto


T = TypeVar("T", bound="ReleaseEventV1")


@_attrs_define
class ReleaseEventV1:
    """
    Attributes:
        checked_at (str): When the server last checked for a latest version. As an ISO timestamp
        is_available (bool): Whether a new version is available
        release_version (ServerVersionResponseDto):
        server_version (ServerVersionResponseDto):
        type_ (None | ReleaseType): Release type
    """

    checked_at: str
    is_available: bool
    release_version: ServerVersionResponseDto
    server_version: ServerVersionResponseDto
    type_: None | ReleaseType
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        checked_at = self.checked_at

        is_available = self.is_available

        release_version = self.release_version.to_dict()

        server_version = self.server_version.to_dict()

        type_: None | str
        if isinstance(self.type_, ReleaseType):
            type_ = self.type_.value
        else:
            type_ = self.type_

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "checkedAt": checked_at,
                "isAvailable": is_available,
                "releaseVersion": release_version,
                "serverVersion": server_version,
                "type": type_,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.server_version_response_dto import ServerVersionResponseDto  # noqa: PLC0415

        d = dict(src_dict)
        checked_at = d.pop("checkedAt")

        is_available = d.pop("isAvailable")

        release_version = ServerVersionResponseDto.from_dict(d.pop("releaseVersion"))

        server_version = ServerVersionResponseDto.from_dict(d.pop("serverVersion"))

        def _parse_type_(data: object) -> None | ReleaseType:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                type_type_0 = ReleaseType(data)

                return type_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(None | ReleaseType, data)

        type_ = _parse_type_(d.pop("type"))

        release_event_v1 = cls(
            checked_at=checked_at,
            is_available=is_available,
            release_version=release_version,
            server_version=server_version,
            type_=type_,
        )

        release_event_v1.additional_properties = d
        return release_event_v1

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
