from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_apprise_dto import AdminConfigAppriseDto
    from ..models.admin_config_smtp_dto import AdminConfigSmtpDto


T = TypeVar("T", bound="AdminConfigNotificationsDto")


@_attrs_define
class AdminConfigNotificationsDto:
    """
    Attributes:
        apprise (AdminConfigAppriseDto):
        smtp (AdminConfigSmtpDto):
    """

    apprise: AdminConfigAppriseDto
    smtp: AdminConfigSmtpDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        apprise = self.apprise.to_dict()

        smtp = self.smtp.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "apprise": apprise,
                "smtp": smtp,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_apprise_dto import AdminConfigAppriseDto  # noqa: PLC0415
        from ..models.admin_config_smtp_dto import AdminConfigSmtpDto  # noqa: PLC0415

        d = dict(src_dict)
        apprise = AdminConfigAppriseDto.from_dict(d.pop("apprise"))

        smtp = AdminConfigSmtpDto.from_dict(d.pop("smtp"))

        admin_config_notifications_dto = cls(
            apprise=apprise,
            smtp=smtp,
        )

        admin_config_notifications_dto.additional_properties = d
        return admin_config_notifications_dto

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
