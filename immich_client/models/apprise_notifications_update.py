from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="AppriseNotificationsUpdate")


@_attrs_define
class AppriseNotificationsUpdate:
    """
    Attributes:
        album_invite (bool | Unset): Whether to receive Apprise notifications for album invites
        album_update (bool | Unset): Whether to receive Apprise notifications for album updates
        enabled (bool | Unset): Whether Apprise notifications are enabled
        tag (str | Unset): Tag to notify in that configuration
        urls (list[str] | Unset): Apprise URLs to notify
        use_server_config (bool | Unset): Whether to notify through the Apprise configuration set by the administrator
            instead of the URLs
    """

    album_invite: bool | Unset = UNSET
    album_update: bool | Unset = UNSET
    enabled: bool | Unset = UNSET
    tag: str | Unset = UNSET
    urls: list[str] | Unset = UNSET
    use_server_config: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        album_invite = self.album_invite

        album_update = self.album_update

        enabled = self.enabled

        tag = self.tag

        urls: list[str] | Unset = UNSET
        if not isinstance(self.urls, Unset):
            urls = self.urls

        use_server_config = self.use_server_config

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if album_invite is not UNSET:
            field_dict["albumInvite"] = album_invite
        if album_update is not UNSET:
            field_dict["albumUpdate"] = album_update
        if enabled is not UNSET:
            field_dict["enabled"] = enabled
        if tag is not UNSET:
            field_dict["tag"] = tag
        if urls is not UNSET:
            field_dict["urls"] = urls
        if use_server_config is not UNSET:
            field_dict["useServerConfig"] = use_server_config

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        album_invite = d.pop("albumInvite", UNSET)

        album_update = d.pop("albumUpdate", UNSET)

        enabled = d.pop("enabled", UNSET)

        tag = d.pop("tag", UNSET)

        urls = cast(list[str], d.pop("urls", UNSET))

        use_server_config = d.pop("useServerConfig", UNSET)

        apprise_notifications_update = cls(
            album_invite=album_invite,
            album_update=album_update,
            enabled=enabled,
            tag=tag,
            urls=urls,
            use_server_config=use_server_config,
        )

        apprise_notifications_update.additional_properties = d
        return apprise_notifications_update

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
