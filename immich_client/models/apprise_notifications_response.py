from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="AppriseNotificationsResponse")


@_attrs_define
class AppriseNotificationsResponse:
    """
    Attributes:
        album_invite (bool): Whether to receive Apprise notifications for album invites
        album_update (bool): Whether to receive Apprise notifications for album updates
        enabled (bool): Whether Apprise notifications are enabled
        tag (str): Tag to notify in that configuration
        urls (list[str]): Apprise URLs to notify
        use_server_config (bool): Whether to notify through the Apprise configuration set by the administrator instead
            of the URLs
    """

    album_invite: bool
    album_update: bool
    enabled: bool
    tag: str
    urls: list[str]
    use_server_config: bool
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        album_invite = self.album_invite

        album_update = self.album_update

        enabled = self.enabled

        tag = self.tag

        urls = self.urls

        use_server_config = self.use_server_config

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "albumInvite": album_invite,
                "albumUpdate": album_update,
                "enabled": enabled,
                "tag": tag,
                "urls": urls,
                "useServerConfig": use_server_config,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        album_invite = d.pop("albumInvite")

        album_update = d.pop("albumUpdate")

        enabled = d.pop("enabled")

        tag = d.pop("tag")

        urls = cast(list[str], d.pop("urls"))

        use_server_config = d.pop("useServerConfig")

        apprise_notifications_response = cls(
            album_invite=album_invite,
            album_update=album_update,
            enabled=enabled,
            tag=tag,
            urls=urls,
            use_server_config=use_server_config,
        )

        apprise_notifications_response.additional_properties = d
        return apprise_notifications_response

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
