from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.people_user_response_dto import PeopleUserResponseDto
    from ..models.person_other_response_dto import PersonOtherResponseDto


T = TypeVar("T", bound="PersonResponseDto")


@_attrs_define
class PersonResponseDto:
    """
    Attributes:
        birth_date (datetime.date | None): Person date of birth
        id (UUID): Person ID
        is_hidden (bool): Is hidden
        name (None | str): Person name
        other_people (list[PersonOtherResponseDto]):
        shared_by (list[PeopleUserResponseDto]): Users that gave the current user access to this person
        shared_with (list[PeopleUserResponseDto]): Users the current user gave access to this person
        thumbnail_path (None | str): Thumbnail path
        color (str | Unset): Person color (hex)
        is_favorite (bool | Unset): Is favorite
        updated_at (datetime.datetime | Unset): Last update date
    """

    birth_date: datetime.date | None
    id: UUID
    is_hidden: bool
    name: None | str
    other_people: list[PersonOtherResponseDto]
    shared_by: list[PeopleUserResponseDto]
    shared_with: list[PeopleUserResponseDto]
    thumbnail_path: None | str
    color: str | Unset = UNSET
    is_favorite: bool | Unset = UNSET
    updated_at: datetime.datetime | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        birth_date: None | str
        if isinstance(self.birth_date, datetime.date):
            birth_date = self.birth_date.isoformat()
        else:
            birth_date = self.birth_date

        id = str(self.id)

        is_hidden = self.is_hidden

        name: None | str
        name = self.name

        other_people = []
        for other_people_item_data in self.other_people:
            other_people_item = other_people_item_data.to_dict()
            other_people.append(other_people_item)

        shared_by = []
        for shared_by_item_data in self.shared_by:
            shared_by_item = shared_by_item_data.to_dict()
            shared_by.append(shared_by_item)

        shared_with = []
        for shared_with_item_data in self.shared_with:
            shared_with_item = shared_with_item_data.to_dict()
            shared_with.append(shared_with_item)

        thumbnail_path: None | str
        thumbnail_path = self.thumbnail_path

        color = self.color

        is_favorite = self.is_favorite

        updated_at: str | Unset = UNSET
        if not isinstance(self.updated_at, Unset):
            updated_at = self.updated_at.isoformat()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "birthDate": birth_date,
                "id": id,
                "isHidden": is_hidden,
                "name": name,
                "otherPeople": other_people,
                "sharedBy": shared_by,
                "sharedWith": shared_with,
                "thumbnailPath": thumbnail_path,
            }
        )
        if color is not UNSET:
            field_dict["color"] = color
        if is_favorite is not UNSET:
            field_dict["isFavorite"] = is_favorite
        if updated_at is not UNSET:
            field_dict["updatedAt"] = updated_at

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.people_user_response_dto import PeopleUserResponseDto  # noqa: PLC0415
        from ..models.person_other_response_dto import PersonOtherResponseDto  # noqa: PLC0415

        d = dict(src_dict)

        def _parse_birth_date(data: object) -> datetime.date | None:
            if data is None:
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                birth_date_type_0 = datetime.date.fromisoformat(data)

                return birth_date_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(datetime.date | None, data)

        birth_date = _parse_birth_date(d.pop("birthDate"))

        id = UUID(d.pop("id"))

        is_hidden = d.pop("isHidden")

        def _parse_name(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        name = _parse_name(d.pop("name"))

        other_people = []
        _other_people = d.pop("otherPeople")
        for other_people_item_data in _other_people:
            other_people_item = PersonOtherResponseDto.from_dict(other_people_item_data)

            other_people.append(other_people_item)

        shared_by = []
        _shared_by = d.pop("sharedBy")
        for shared_by_item_data in _shared_by:
            shared_by_item = PeopleUserResponseDto.from_dict(shared_by_item_data)

            shared_by.append(shared_by_item)

        shared_with = []
        _shared_with = d.pop("sharedWith")
        for shared_with_item_data in _shared_with:
            shared_with_item = PeopleUserResponseDto.from_dict(shared_with_item_data)

            shared_with.append(shared_with_item)

        def _parse_thumbnail_path(data: object) -> None | str:
            if data is None:
                return data
            return cast(None | str, data)

        thumbnail_path = _parse_thumbnail_path(d.pop("thumbnailPath"))

        color = d.pop("color", UNSET)

        is_favorite = d.pop("isFavorite", UNSET)

        _updated_at = d.pop("updatedAt", UNSET)
        updated_at: datetime.datetime | Unset
        if isinstance(_updated_at, Unset):
            updated_at = UNSET
        else:
            updated_at = datetime.datetime.fromisoformat(_updated_at)

        person_response_dto = cls(
            birth_date=birth_date,
            id=id,
            is_hidden=is_hidden,
            name=name,
            other_people=other_people,
            shared_by=shared_by,
            shared_with=shared_with,
            thumbnail_path=thumbnail_path,
            color=color,
            is_favorite=is_favorite,
            updated_at=updated_at,
        )

        person_response_dto.additional_properties = d
        return person_response_dto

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
