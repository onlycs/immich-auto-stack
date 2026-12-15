from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.user_config_f_fmpeg_dto import UserConfigFFmpegDto
    from ..models.user_config_image_dto import UserConfigImageDto
    from ..models.user_config_machine_learning_dto import UserConfigMachineLearningDto
    from ..models.user_config_map_dto import UserConfigMapDto
    from ..models.user_config_notifications_dto import UserConfigNotificationsDto
    from ..models.user_config_o_auth_dto import UserConfigOAuthDto
    from ..models.user_config_passkey_dto import UserConfigPasskeyDto
    from ..models.user_config_password_login_dto import UserConfigPasswordLoginDto
    from ..models.user_config_reverse_geocoding_dto import UserConfigReverseGeocodingDto
    from ..models.user_config_server_dto import UserConfigServerDto
    from ..models.user_config_trash_dto import UserConfigTrashDto
    from ..models.user_config_user_dto import UserConfigUserDto


T = TypeVar("T", bound="UserConfigDto")


@_attrs_define
class UserConfigDto:
    """Configuration properties that are visible to a logged user

    Attributes:
        ffmpeg (UserConfigFFmpegDto):
        image (UserConfigImageDto):
        machine_learning (UserConfigMachineLearningDto):
        map_ (UserConfigMapDto):
        notifications (UserConfigNotificationsDto):
        oauth (UserConfigOAuthDto):
        passkey (UserConfigPasskeyDto):
        password_login (UserConfigPasswordLoginDto):
        reverse_geocoding (UserConfigReverseGeocodingDto):
        server (UserConfigServerDto):
        trash (UserConfigTrashDto):
        user (UserConfigUserDto):
    """

    ffmpeg: UserConfigFFmpegDto
    image: UserConfigImageDto
    machine_learning: UserConfigMachineLearningDto
    map_: UserConfigMapDto
    notifications: UserConfigNotificationsDto
    oauth: UserConfigOAuthDto
    passkey: UserConfigPasskeyDto
    password_login: UserConfigPasswordLoginDto
    reverse_geocoding: UserConfigReverseGeocodingDto
    server: UserConfigServerDto
    trash: UserConfigTrashDto
    user: UserConfigUserDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        ffmpeg = self.ffmpeg.to_dict()

        image = self.image.to_dict()

        machine_learning = self.machine_learning.to_dict()

        map_ = self.map_.to_dict()

        notifications = self.notifications.to_dict()

        oauth = self.oauth.to_dict()

        passkey = self.passkey.to_dict()

        password_login = self.password_login.to_dict()

        reverse_geocoding = self.reverse_geocoding.to_dict()

        server = self.server.to_dict()

        trash = self.trash.to_dict()

        user = self.user.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "ffmpeg": ffmpeg,
                "image": image,
                "machineLearning": machine_learning,
                "map": map_,
                "notifications": notifications,
                "oauth": oauth,
                "passkey": passkey,
                "passwordLogin": password_login,
                "reverseGeocoding": reverse_geocoding,
                "server": server,
                "trash": trash,
                "user": user,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.user_config_f_fmpeg_dto import UserConfigFFmpegDto  # noqa: PLC0415
        from ..models.user_config_image_dto import UserConfigImageDto  # noqa: PLC0415
        from ..models.user_config_machine_learning_dto import UserConfigMachineLearningDto  # noqa: PLC0415
        from ..models.user_config_map_dto import UserConfigMapDto  # noqa: PLC0415
        from ..models.user_config_notifications_dto import UserConfigNotificationsDto  # noqa: PLC0415
        from ..models.user_config_o_auth_dto import UserConfigOAuthDto  # noqa: PLC0415
        from ..models.user_config_passkey_dto import UserConfigPasskeyDto  # noqa: PLC0415
        from ..models.user_config_password_login_dto import UserConfigPasswordLoginDto  # noqa: PLC0415
        from ..models.user_config_reverse_geocoding_dto import UserConfigReverseGeocodingDto  # noqa: PLC0415
        from ..models.user_config_server_dto import UserConfigServerDto  # noqa: PLC0415
        from ..models.user_config_trash_dto import UserConfigTrashDto  # noqa: PLC0415
        from ..models.user_config_user_dto import UserConfigUserDto  # noqa: PLC0415

        d = dict(src_dict)
        ffmpeg = UserConfigFFmpegDto.from_dict(d.pop("ffmpeg"))

        image = UserConfigImageDto.from_dict(d.pop("image"))

        machine_learning = UserConfigMachineLearningDto.from_dict(d.pop("machineLearning"))

        map_ = UserConfigMapDto.from_dict(d.pop("map"))

        notifications = UserConfigNotificationsDto.from_dict(d.pop("notifications"))

        oauth = UserConfigOAuthDto.from_dict(d.pop("oauth"))

        passkey = UserConfigPasskeyDto.from_dict(d.pop("passkey"))

        password_login = UserConfigPasswordLoginDto.from_dict(d.pop("passwordLogin"))

        reverse_geocoding = UserConfigReverseGeocodingDto.from_dict(d.pop("reverseGeocoding"))

        server = UserConfigServerDto.from_dict(d.pop("server"))

        trash = UserConfigTrashDto.from_dict(d.pop("trash"))

        user = UserConfigUserDto.from_dict(d.pop("user"))

        user_config_dto = cls(
            ffmpeg=ffmpeg,
            image=image,
            machine_learning=machine_learning,
            map_=map_,
            notifications=notifications,
            oauth=oauth,
            passkey=passkey,
            password_login=password_login,
            reverse_geocoding=reverse_geocoding,
            server=server,
            trash=trash,
            user=user,
        )

        user_config_dto.additional_properties = d
        return user_config_dto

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
