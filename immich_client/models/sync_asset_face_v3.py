from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="SyncAssetFaceV3")


@_attrs_define
class SyncAssetFaceV3:
    """
    Attributes:
        asset_id (UUID): Asset ID
        bounding_box_x1 (int): Bounding box X1
        bounding_box_x2 (int): Bounding box X2
        bounding_box_y1 (int): Bounding box Y1
        bounding_box_y2 (int): Bounding box Y2
        deleted_at (datetime.datetime | None): Face deleted at Example: 2024-01-01T00:00:00.000Z.
        id (UUID): Asset face ID
        image_height (int): Image height
        image_width (int): Image width
        is_visible (bool): Is the face visible in the asset
        person_id (None | str): Person ID
        source_type (str): Source type
    """

    asset_id: UUID
    bounding_box_x1: int
    bounding_box_x2: int
    bounding_box_y1: int
    bounding_box_y2: int
    deleted_at: datetime.datetime | None
    id: UUID
    image_height: int
    image_width: int
    is_visible: bool
    person_id: None | str
    source_type: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        asset_id = str(self.asset_id)

        bounding_box_x1 = self.bounding_box_x1

        bounding_box_x2 = self.bounding_box_x2

        bounding_box_y1 = self.bounding_box_y1

        bounding_box_y2 = self.bounding_box_y2

        deleted_at: None | str
        if isinstance(self.deleted_at, datetime.datetime):
            deleted_at = self.deleted_at.isoformat()
        else:
            deleted_at = self.deleted_at

        id = str(self.id)

        image_height = self.image_height

        image_width = self.image_width

        is_visible = self.is_visible

        person_id: None | str
        person_id = self.person_id

        source_type = self.source_type

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "assetId": asset_id,
                "boundingBoxX1": bounding_box_x1,
                "boundingBoxX2": bounding_box_x2,
                "boundingBoxY1": bounding_box_y1,
                "boundingBoxY2": bounding_box_y2,
                "deletedAt": deleted_at,
                "id": id,
                "imageHeight": image_height,
                "imageWidth": image_width,
                "isVisible": is_visible,
                "personId": person_id,
                "sourceType": source_type,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        asset_id = UUID(d.pop("assetId"))

        bounding_box_x1 = d.pop("boundingBoxX1")

        bounding_box_x2 = d.pop("boundingBoxX2")

        bounding_box_y1 = d.pop("boundingBoxY1")

        bounding_box_y2 = d.pop("boundingBoxY2")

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

        id = UUID(d.pop("id"))

        image_height = d.pop("imageHeight")

        image_width = d.pop("imageWidth")

        is_visible = d.pop("isVisible")

        def _parse_person_id(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        person_id = _parse_person_id(d.pop("personId"))

        source_type = d.pop("sourceType")

        sync_asset_face_v3 = cls(
            asset_id=asset_id,
            bounding_box_x1=bounding_box_x1,
            bounding_box_x2=bounding_box_x2,
            bounding_box_y1=bounding_box_y1,
            bounding_box_y2=bounding_box_y2,
            deleted_at=deleted_at,
            id=id,
            image_height=image_height,
            image_width=image_width,
            is_visible=is_visible,
            person_id=person_id,
            source_type=source_type,
        )

        sync_asset_face_v3.additional_properties = d
        return sync_asset_face_v3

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
