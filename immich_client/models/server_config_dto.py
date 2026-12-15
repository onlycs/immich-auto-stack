from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="ServerConfigDto")


@_attrs_define
class ServerConfigDto:
    """
    Attributes:
        external_domain (str): External domain URL
        is_initialized (bool): Whether the server has been initialized
        is_onboarded (bool): Whether the admin has completed onboarding
        login_page_message (str): Login page message
        maintenance_mode (bool): Whether maintenance mode is active
        map_dark_style_url (str): Map dark style URL
        map_light_style_url (str): Map light style URL
        min_faces (int): People min faces server default
        oauth_button_text (str): OAuth button text
        public_users (bool): Whether public user registration is enabled
        trash_days (int): Number of days before trashed assets are permanently deleted
        user_delete_delay (int): Delay in days before deleted users are permanently removed
        oauth_account_management_url (str | Unset): OAuth account management URL Default: ''.
    """

    external_domain: str
    is_initialized: bool
    is_onboarded: bool
    login_page_message: str
    maintenance_mode: bool
    map_dark_style_url: str
    map_light_style_url: str
    min_faces: int
    oauth_button_text: str
    public_users: bool
    trash_days: int
    user_delete_delay: int
    oauth_account_management_url: str | Unset = ""
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        external_domain = self.external_domain

        is_initialized = self.is_initialized

        is_onboarded = self.is_onboarded

        login_page_message = self.login_page_message

        maintenance_mode = self.maintenance_mode

        map_dark_style_url = self.map_dark_style_url

        map_light_style_url = self.map_light_style_url

        min_faces = self.min_faces

        oauth_button_text = self.oauth_button_text

        public_users = self.public_users

        trash_days = self.trash_days

        user_delete_delay = self.user_delete_delay

        oauth_account_management_url = self.oauth_account_management_url

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "externalDomain": external_domain,
                "isInitialized": is_initialized,
                "isOnboarded": is_onboarded,
                "loginPageMessage": login_page_message,
                "maintenanceMode": maintenance_mode,
                "mapDarkStyleUrl": map_dark_style_url,
                "mapLightStyleUrl": map_light_style_url,
                "minFaces": min_faces,
                "oauthButtonText": oauth_button_text,
                "publicUsers": public_users,
                "trashDays": trash_days,
                "userDeleteDelay": user_delete_delay,
            }
        )
        if oauth_account_management_url is not UNSET:
            field_dict["oauthAccountManagementUrl"] = oauth_account_management_url

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        external_domain = d.pop("externalDomain")

        is_initialized = d.pop("isInitialized")

        is_onboarded = d.pop("isOnboarded")

        login_page_message = d.pop("loginPageMessage")

        maintenance_mode = d.pop("maintenanceMode")

        map_dark_style_url = d.pop("mapDarkStyleUrl")

        map_light_style_url = d.pop("mapLightStyleUrl")

        min_faces = d.pop("minFaces")

        oauth_button_text = d.pop("oauthButtonText")

        public_users = d.pop("publicUsers")

        trash_days = d.pop("trashDays")

        user_delete_delay = d.pop("userDeleteDelay")

        oauth_account_management_url = d.pop("oauthAccountManagementUrl", UNSET)

        server_config_dto = cls(
            external_domain=external_domain,
            is_initialized=is_initialized,
            is_onboarded=is_onboarded,
            login_page_message=login_page_message,
            maintenance_mode=maintenance_mode,
            map_dark_style_url=map_dark_style_url,
            map_light_style_url=map_light_style_url,
            min_faces=min_faces,
            oauth_button_text=oauth_button_text,
            public_users=public_users,
            trash_days=trash_days,
            user_delete_delay=user_delete_delay,
            oauth_account_management_url=oauth_account_management_url,
        )

        server_config_dto.additional_properties = d
        return server_config_dto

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
