from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.public_config_f_fmpeg_dto import PublicConfigFFmpegDto
    from ..models.public_config_map_dto import PublicConfigMapDto
    from ..models.public_config_o_auth_dto import PublicConfigOAuthDto
    from ..models.public_config_passkey_dto import PublicConfigPasskeyDto
    from ..models.public_config_password_login_dto import PublicConfigPasswordLoginDto
    from ..models.public_config_server_dto import PublicConfigServerDto


T = TypeVar("T", bound="PublicConfigDto")


@_attrs_define
class PublicConfigDto:
    """Configuration properties that are visible to everyone

    Attributes:
        ffmpeg (PublicConfigFFmpegDto):
        map_ (PublicConfigMapDto):
        oauth (PublicConfigOAuthDto):
        passkey (PublicConfigPasskeyDto):
        password_login (PublicConfigPasswordLoginDto):
        server (PublicConfigServerDto):
    """

    ffmpeg: PublicConfigFFmpegDto
    map_: PublicConfigMapDto
    oauth: PublicConfigOAuthDto
    passkey: PublicConfigPasskeyDto
    password_login: PublicConfigPasswordLoginDto
    server: PublicConfigServerDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        ffmpeg = self.ffmpeg.to_dict()

        map_ = self.map_.to_dict()

        oauth = self.oauth.to_dict()

        passkey = self.passkey.to_dict()

        password_login = self.password_login.to_dict()

        server = self.server.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "ffmpeg": ffmpeg,
                "map": map_,
                "oauth": oauth,
                "passkey": passkey,
                "passwordLogin": password_login,
                "server": server,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.public_config_f_fmpeg_dto import PublicConfigFFmpegDto  # noqa: PLC0415
        from ..models.public_config_map_dto import PublicConfigMapDto  # noqa: PLC0415
        from ..models.public_config_o_auth_dto import PublicConfigOAuthDto  # noqa: PLC0415
        from ..models.public_config_passkey_dto import PublicConfigPasskeyDto  # noqa: PLC0415
        from ..models.public_config_password_login_dto import PublicConfigPasswordLoginDto  # noqa: PLC0415
        from ..models.public_config_server_dto import PublicConfigServerDto  # noqa: PLC0415

        d = dict(src_dict)
        ffmpeg = PublicConfigFFmpegDto.from_dict(d.pop("ffmpeg"))

        map_ = PublicConfigMapDto.from_dict(d.pop("map"))

        oauth = PublicConfigOAuthDto.from_dict(d.pop("oauth"))

        passkey = PublicConfigPasskeyDto.from_dict(d.pop("passkey"))

        password_login = PublicConfigPasswordLoginDto.from_dict(d.pop("passwordLogin"))

        server = PublicConfigServerDto.from_dict(d.pop("server"))

        public_config_dto = cls(
            ffmpeg=ffmpeg,
            map_=map_,
            oauth=oauth,
            passkey=passkey,
            password_login=password_login,
            server=server,
        )

        public_config_dto.additional_properties = d
        return public_config_dto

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
