from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_smtp_transport_dto import AdminConfigSmtpTransportDto


T = TypeVar("T", bound="AdminConfigSmtpDto")


@_attrs_define
class AdminConfigSmtpDto:
    """
    Attributes:
        enabled (bool): Whether SMTP email notifications are enabled
        from_ (str): Email address to send from
        reply_to (str): Email address for replies
        transport (AdminConfigSmtpTransportDto):
    """

    enabled: bool
    from_: str
    reply_to: str
    transport: AdminConfigSmtpTransportDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        enabled = self.enabled

        from_ = self.from_

        reply_to = self.reply_to

        transport = self.transport.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "enabled": enabled,
                "from": from_,
                "replyTo": reply_to,
                "transport": transport,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_smtp_transport_dto import AdminConfigSmtpTransportDto  # noqa: PLC0415

        d = dict(src_dict)
        enabled = d.pop("enabled")

        from_ = d.pop("from")

        reply_to = d.pop("replyTo")

        transport = AdminConfigSmtpTransportDto.from_dict(d.pop("transport"))

        admin_config_smtp_dto = cls(
            enabled=enabled,
            from_=from_,
            reply_to=reply_to,
            transport=transport,
        )

        admin_config_smtp_dto.additional_properties = d
        return admin_config_smtp_dto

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
