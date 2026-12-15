from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_type_enum import AssetTypeEnum
from ..models.asset_visibility import AssetVisibility

T = TypeVar("T", bound="SyncAssetV2")


@_attrs_define
class SyncAssetV2:
    """
    Attributes:
        checksum (str): Checksum
        created_at (datetime.datetime | None): Uploaded to Immich at Example: 2024-01-01T00:00:00.000Z.
        deleted_at (datetime.datetime | None): Deleted at Example: 2024-01-01T00:00:00.000Z.
        duration (int | None): Duration
        file_created_at (datetime.datetime | None): File created at Example: 2024-01-01T00:00:00.000Z.
        file_modified_at (datetime.datetime | None): File modified at Example: 2024-01-01T00:00:00.000Z.
        height (int | None): Asset height
        id (UUID): Asset ID
        is_edited (bool): Is edited
        is_favorite (bool): Is favorite
        library_id (None | str): Library ID
        live_photo_video_id (None | str): Live photo video ID
        local_date_time (datetime.datetime | None): Local date time Example: 2024-01-01T00:00:00.000Z.
        original_file_name (str): Original file name
        owner_id (UUID): Owner ID
        stack_id (None | str): Stack ID
        thumbhash (None | str): Thumbhash
        type_ (AssetTypeEnum): Asset type
        visibility (AssetVisibility): Asset visibility
        width (int | None): Asset width
    """

    checksum: str
    created_at: datetime.datetime | None
    deleted_at: datetime.datetime | None
    duration: int | None
    file_created_at: datetime.datetime | None
    file_modified_at: datetime.datetime | None
    height: int | None
    id: UUID
    is_edited: bool
    is_favorite: bool
    library_id: None | str
    live_photo_video_id: None | str
    local_date_time: datetime.datetime | None
    original_file_name: str
    owner_id: UUID
    stack_id: None | str
    thumbhash: None | str
    type_: AssetTypeEnum
    visibility: AssetVisibility
    width: int | None
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        checksum = self.checksum

        created_at: None | str
        if isinstance(self.created_at, datetime.datetime):
            created_at = self.created_at.isoformat()
        else:
            created_at = self.created_at

        deleted_at: None | str
        if isinstance(self.deleted_at, datetime.datetime):
            deleted_at = self.deleted_at.isoformat()
        else:
            deleted_at = self.deleted_at

        duration: int | None
        duration = self.duration

        file_created_at: None | str
        if isinstance(self.file_created_at, datetime.datetime):
            file_created_at = self.file_created_at.isoformat()
        else:
            file_created_at = self.file_created_at

        file_modified_at: None | str
        if isinstance(self.file_modified_at, datetime.datetime):
            file_modified_at = self.file_modified_at.isoformat()
        else:
            file_modified_at = self.file_modified_at

        height: int | None
        height = self.height

        id = str(self.id)

        is_edited = self.is_edited

        is_favorite = self.is_favorite

        library_id: None | str
        library_id = self.library_id

        live_photo_video_id: None | str
        live_photo_video_id = self.live_photo_video_id

        local_date_time: None | str
        if isinstance(self.local_date_time, datetime.datetime):
            local_date_time = self.local_date_time.isoformat()
        else:
            local_date_time = self.local_date_time

        original_file_name = self.original_file_name

        owner_id = str(self.owner_id)

        stack_id: None | str
        stack_id = self.stack_id

        thumbhash: None | str
        thumbhash = self.thumbhash

        type_ = self.type_.value

        visibility = self.visibility.value

        width: int | None
        width = self.width

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "checksum": checksum,
                "createdAt": created_at,
                "deletedAt": deleted_at,
                "duration": duration,
                "fileCreatedAt": file_created_at,
                "fileModifiedAt": file_modified_at,
                "height": height,
                "id": id,
                "isEdited": is_edited,
                "isFavorite": is_favorite,
                "libraryId": library_id,
                "livePhotoVideoId": live_photo_video_id,
                "localDateTime": local_date_time,
                "originalFileName": original_file_name,
                "ownerId": owner_id,
                "stackId": stack_id,
                "thumbhash": thumbhash,
                "type": type_,
                "visibility": visibility,
                "width": width,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        checksum = d.pop("checksum")

        def _parse_created_at(data: object) -> datetime.datetime | None:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                created_at_type_0 = datetime.datetime.fromisoformat(data)

                return created_at_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.datetime | None, data)

        created_at = _parse_created_at(d.pop("createdAt"))

        def _parse_deleted_at(data: object) -> datetime.datetime | None:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                deleted_at_type_0 = datetime.datetime.fromisoformat(data)

                return deleted_at_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.datetime | None, data)

        deleted_at = _parse_deleted_at(d.pop("deletedAt"))

        def _parse_duration(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        duration = _parse_duration(d.pop("duration"))

        def _parse_file_created_at(data: object) -> datetime.datetime | None:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                file_created_at_type_0 = datetime.datetime.fromisoformat(data)

                return file_created_at_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.datetime | None, data)

        file_created_at = _parse_file_created_at(d.pop("fileCreatedAt"))

        def _parse_file_modified_at(data: object) -> datetime.datetime | None:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                file_modified_at_type_0 = datetime.datetime.fromisoformat(data)

                return file_modified_at_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.datetime | None, data)

        file_modified_at = _parse_file_modified_at(d.pop("fileModifiedAt"))

        def _parse_height(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        height = _parse_height(d.pop("height"))

        id = UUID(d.pop("id"))

        is_edited = d.pop("isEdited")

        is_favorite = d.pop("isFavorite")

        def _parse_library_id(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        library_id = _parse_library_id(d.pop("libraryId"))

        def _parse_live_photo_video_id(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        live_photo_video_id = _parse_live_photo_video_id(d.pop("livePhotoVideoId"))

        def _parse_local_date_time(data: object) -> datetime.datetime | None:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                local_date_time_type_0 = datetime.datetime.fromisoformat(data)

                return local_date_time_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.datetime | None, data)

        local_date_time = _parse_local_date_time(d.pop("localDateTime"))

        original_file_name = d.pop("originalFileName")

        owner_id = UUID(d.pop("ownerId"))

        def _parse_stack_id(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        stack_id = _parse_stack_id(d.pop("stackId"))

        def _parse_thumbhash(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        thumbhash = _parse_thumbhash(d.pop("thumbhash"))

        type_ = AssetTypeEnum(d.pop("type"))

        visibility = AssetVisibility(d.pop("visibility"))

        def _parse_width(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        width = _parse_width(d.pop("width"))

        sync_asset_v2 = cls(
            checksum=checksum,
            created_at=created_at,
            deleted_at=deleted_at,
            duration=duration,
            file_created_at=file_created_at,
            file_modified_at=file_modified_at,
            height=height,
            id=id,
            is_edited=is_edited,
            is_favorite=is_favorite,
            library_id=library_id,
            live_photo_video_id=live_photo_video_id,
            local_date_time=local_date_time,
            original_file_name=original_file_name,
            owner_id=owner_id,
            stack_id=stack_id,
            thumbhash=thumbhash,
            type_=type_,
            visibility=visibility,
            width=width,
        )

        sync_asset_v2.additional_properties = d
        return sync_asset_v2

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
