from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_visibility import AssetVisibility
from ..types import UNSET, Unset

T = TypeVar("T", bound="UploadAssetData")


@_attrs_define
class UploadAssetData:
    """
    Attributes:
        file_created_at (datetime.datetime): File creation date Example: 2024-01-01T00:00:00.000Z.
        file_modified_at (datetime.datetime): File modification date Example: 2024-01-01T00:00:00.000Z.
        original_file_name (str): Original filename; non-ASCII names must be sent as a display string
        i_cloud_id (str | Unset): iCloud identifier for assets from iOS devices
        is_favorite (bool | Unset): Favorite status
        live_photo_video_id (UUID | Unset): Live photo ID for assets from iOS devices
        visibility (AssetVisibility | Unset): Asset visibility
    """

    file_created_at: datetime.datetime
    file_modified_at: datetime.datetime
    original_file_name: str
    i_cloud_id: str | Unset = UNSET
    is_favorite: bool | Unset = UNSET
    live_photo_video_id: UUID | Unset = UNSET
    visibility: AssetVisibility | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        file_created_at = self.file_created_at.isoformat()

        file_modified_at = self.file_modified_at.isoformat()

        original_file_name = self.original_file_name

        i_cloud_id = self.i_cloud_id

        is_favorite = self.is_favorite

        live_photo_video_id: str | Unset = UNSET
        if not isinstance(self.live_photo_video_id, Unset):
            live_photo_video_id = str(self.live_photo_video_id)

        visibility: str | Unset = UNSET
        if not isinstance(self.visibility, Unset):
            visibility = self.visibility.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "file-created-at": file_created_at,
                "file-modified-at": file_modified_at,
                "original-file-name": original_file_name,
            }
        )
        if i_cloud_id is not UNSET:
            field_dict["i-cloud-id"] = i_cloud_id
        if is_favorite is not UNSET:
            field_dict["is-favorite"] = is_favorite
        if live_photo_video_id is not UNSET:
            field_dict["live-photo-video-id"] = live_photo_video_id
        if visibility is not UNSET:
            field_dict["visibility"] = visibility

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        file_created_at = datetime.datetime.fromisoformat(d.pop("file-created-at"))

        file_modified_at = datetime.datetime.fromisoformat(d.pop("file-modified-at"))

        original_file_name = d.pop("original-file-name")

        i_cloud_id = d.pop("i-cloud-id", UNSET)

        is_favorite = d.pop("is-favorite", UNSET)

        _live_photo_video_id = d.pop("live-photo-video-id", UNSET)
        live_photo_video_id: UUID | Unset
        if isinstance(_live_photo_video_id, Unset):
            live_photo_video_id = UNSET
        else:
            live_photo_video_id = UUID(_live_photo_video_id)

        _visibility = d.pop("visibility", UNSET)
        visibility: AssetVisibility | Unset
        if isinstance(_visibility, Unset):
            visibility = UNSET
        else:
            visibility = AssetVisibility(_visibility)

        upload_asset_data = cls(
            file_created_at=file_created_at,
            file_modified_at=file_modified_at,
            original_file_name=original_file_name,
            i_cloud_id=i_cloud_id,
            is_favorite=is_favorite,
            live_photo_video_id=live_photo_video_id,
            visibility=visibility,
        )

        upload_asset_data.additional_properties = d
        return upload_asset_data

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
