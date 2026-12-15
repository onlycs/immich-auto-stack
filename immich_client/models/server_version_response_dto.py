from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="ServerVersionResponseDto")


@_attrs_define
class ServerVersionResponseDto:
    """
    Attributes:
        feature_level (int): Highest feature level supported by the server, which increments independently of the
            release version
        major (int): Major version number
        minor (int): Minor version number
        patch (int): Patch version number
        prerelease (int | None): Pre-release version number
    """

    feature_level: int
    major: int
    minor: int
    patch: int
    prerelease: int | None
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        feature_level = self.feature_level

        major = self.major

        minor = self.minor

        patch = self.patch

        prerelease: int | None
        prerelease = self.prerelease

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "featureLevel": feature_level,
                "major": major,
                "minor": minor,
                "patch": patch,
                "prerelease": prerelease,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        feature_level = d.pop("featureLevel")

        major = d.pop("major")

        minor = d.pop("minor")

        patch = d.pop("patch")

        def _parse_prerelease(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        prerelease = _parse_prerelease(d.pop("prerelease"))

        server_version_response_dto = cls(
            feature_level=feature_level,
            major=major,
            minor=minor,
            patch=patch,
            prerelease=prerelease,
        )

        server_version_response_dto.additional_properties = d
        return server_version_response_dto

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
