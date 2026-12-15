from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.colorspace import Colorspace

if TYPE_CHECKING:
    from ..models.admin_config_generated_fullsize_image_dto import AdminConfigGeneratedFullsizeImageDto
    from ..models.admin_config_generated_image_dto import AdminConfigGeneratedImageDto


T = TypeVar("T", bound="AdminConfigImageDto")


@_attrs_define
class AdminConfigImageDto:
    """
    Attributes:
        colorspace (Colorspace): Colorspace
        extract_embedded (bool): Extract embedded
        fullsize (AdminConfigGeneratedFullsizeImageDto):
        preview (AdminConfigGeneratedImageDto):
        thumbnail (AdminConfigGeneratedImageDto):
    """

    colorspace: Colorspace
    extract_embedded: bool
    fullsize: AdminConfigGeneratedFullsizeImageDto
    preview: AdminConfigGeneratedImageDto
    thumbnail: AdminConfigGeneratedImageDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        colorspace = self.colorspace.value

        extract_embedded = self.extract_embedded

        fullsize = self.fullsize.to_dict()

        preview = self.preview.to_dict()

        thumbnail = self.thumbnail.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "colorspace": colorspace,
                "extractEmbedded": extract_embedded,
                "fullsize": fullsize,
                "preview": preview,
                "thumbnail": thumbnail,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_generated_fullsize_image_dto import AdminConfigGeneratedFullsizeImageDto  # noqa: PLC0415
        from ..models.admin_config_generated_image_dto import AdminConfigGeneratedImageDto  # noqa: PLC0415

        d = dict(src_dict)
        colorspace = Colorspace(d.pop("colorspace"))

        extract_embedded = d.pop("extractEmbedded")

        fullsize = AdminConfigGeneratedFullsizeImageDto.from_dict(d.pop("fullsize"))

        preview = AdminConfigGeneratedImageDto.from_dict(d.pop("preview"))

        thumbnail = AdminConfigGeneratedImageDto.from_dict(d.pop("thumbnail"))

        admin_config_image_dto = cls(
            colorspace=colorspace,
            extract_embedded=extract_embedded,
            fullsize=fullsize,
            preview=preview,
            thumbnail=thumbnail,
        )

        admin_config_image_dto.additional_properties = d
        return admin_config_image_dto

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
