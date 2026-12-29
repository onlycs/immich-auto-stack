from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="PeopleUpdateItem")


@_attrs_define
class PeopleUpdateItem:
    """
    Attributes:
        id (UUID): Person ID
        birth_date (datetime.date | None | Unset): Person date of birth
        color (None | str | Unset): Person color (hex)
        feature_face_asset_id (UUID | Unset): Asset ID used for feature face thumbnail
        is_favorite (bool | Unset): Mark as favorite
        is_hidden (bool | Unset): Person visibility (hidden)
        name (None | str | Unset): Person name
        user_id (UUID | Unset): Restrict the update to the person record of this User ID
    """

    id: UUID
    birth_date: datetime.date | None | Unset = UNSET
    color: None | str | Unset = UNSET
    feature_face_asset_id: UUID | Unset = UNSET
    is_favorite: bool | Unset = UNSET
    is_hidden: bool | Unset = UNSET
    name: None | str | Unset = UNSET
    user_id: UUID | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        id = str(self.id)

        birth_date: None | str | Unset
        if isinstance(self.birth_date, Unset):
            birth_date = UNSET
        elif isinstance(self.birth_date, datetime.date):
            birth_date = self.birth_date.isoformat()
        else:
            birth_date = self.birth_date

        color: None | str | Unset
        if isinstance(self.color, Unset):
            color = UNSET
        else:
            color = self.color

        feature_face_asset_id: str | Unset = UNSET
        if not isinstance(self.feature_face_asset_id, Unset):
            feature_face_asset_id = str(self.feature_face_asset_id)

        is_favorite = self.is_favorite

        is_hidden = self.is_hidden

        name: None | str | Unset
        if isinstance(self.name, Unset):
            name = UNSET
        else:
            name = self.name

        user_id: str | Unset = UNSET
        if not isinstance(self.user_id, Unset):
            user_id = str(self.user_id)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "id": id,
            }
        )
        if birth_date is not UNSET:
            field_dict["birthDate"] = birth_date
        if color is not UNSET:
            field_dict["color"] = color
        if feature_face_asset_id is not UNSET:
            field_dict["featureFaceAssetId"] = feature_face_asset_id
        if is_favorite is not UNSET:
            field_dict["isFavorite"] = is_favorite
        if is_hidden is not UNSET:
            field_dict["isHidden"] = is_hidden
        if name is not UNSET:
            field_dict["name"] = name
        if user_id is not UNSET:
            field_dict["userId"] = user_id

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        id = UUID(d.pop("id"))

        def _parse_birth_date(data: object) -> datetime.date | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                birth_date_type_0 = datetime.date.fromisoformat(data)

                return birth_date_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.date | None | Unset, data)

        birth_date = _parse_birth_date(d.pop("birthDate", UNSET))

        def _parse_color(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        color = _parse_color(d.pop("color", UNSET))

        _feature_face_asset_id = d.pop("featureFaceAssetId", UNSET)
        feature_face_asset_id: UUID | Unset
        if isinstance(_feature_face_asset_id, Unset):
            feature_face_asset_id = UNSET
        else:
            feature_face_asset_id = UUID(_feature_face_asset_id)

        is_favorite = d.pop("isFavorite", UNSET)

        is_hidden = d.pop("isHidden", UNSET)

        def _parse_name(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        name = _parse_name(d.pop("name", UNSET))

        _user_id = d.pop("userId", UNSET)
        user_id: UUID | Unset
        if isinstance(_user_id, Unset):
            user_id = UNSET
        else:
            user_id = UUID(_user_id)

        people_update_item = cls(
            id=id,
            birth_date=birth_date,
            color=color,
            feature_face_asset_id=feature_face_asset_id,
            is_favorite=is_favorite,
            is_hidden=is_hidden,
            name=name,
            user_id=user_id,
        )

        people_update_item.additional_properties = d
        return people_update_item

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
