from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_order import AssetOrder
from ..models.asset_type_enum import AssetTypeEnum
from ..models.asset_visibility import AssetVisibility
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.search_filter import SearchFilter
    from ..models.search_order import SearchOrder


T = TypeVar("T", bound="MetadataSearchDto")


@_attrs_define
class MetadataSearchDto:
    """
    Attributes:
        album_ids (list[UUID] | Unset): Filter by album IDs
        checksum (str | Unset): Filter by file checksum
        city (None | str | Unset): Filter by city name
        country (None | str | Unset): Filter by country name
        created_after (datetime.datetime | Unset): Filter by creation date (after) Example: 2024-01-01T00:00:00.000Z.
        created_before (datetime.datetime | Unset): Filter by creation date (before) Example: 2024-01-01T00:00:00.000Z.
        cursor (str | Unset): Cursor for the next page of results
        description (str | Unset): Filter by description text
        encoded_video_path (str | Unset): Filter by encoded video file path
        filter_ (SearchFilter | Unset):
        id (UUID | Unset): Filter by asset ID
        is_encoded (bool | Unset): Filter by encoded status
        is_favorite (bool | Unset): Filter by favorite status
        is_motion (bool | Unset): Filter by motion photo status
        is_not_in_album (bool | Unset): Filter assets not in any album
        is_offline (bool | Unset): Filter by offline status
        lens_model (None | str | Unset): Filter by lens model
        library_id (None | Unset | UUID): Library ID to filter by
        make (None | str | Unset): Filter by camera make
        model (None | str | Unset): Filter by camera model
        ocr (str | Unset): Filter by OCR text content
        order (AssetOrder | Unset): Asset sort order
        order_by (SearchOrder | Unset):
        original_file_name (str | Unset): Filter by original file name
        original_path (str | Unset): Filter by original file path
        page (int | Unset): Page number
        person_ids (list[UUID] | Unset): Filter by person IDs
        preview_path (str | Unset): Filter by preview file path
        rating (int | None | Unset): Filter by rating [1-5], or null for unrated
        size (int | Unset): Number of results to return Default: 250.
        state (None | str | Unset): Filter by state/province name
        tag_ids (list[UUID] | None | Unset): Filter by tag IDs
        taken_after (datetime.datetime | Unset): Filter by taken date (after) Example: 2024-01-01T00:00:00.000Z.
        taken_before (datetime.datetime | Unset): Filter by taken date (before) Example: 2024-01-01T00:00:00.000Z.
        thumbnail_path (str | Unset): Filter by thumbnail file path
        trashed_after (datetime.datetime | Unset): Filter by trash date (after) Example: 2024-01-01T00:00:00.000Z.
        trashed_before (datetime.datetime | Unset): Filter by trash date (before) Example: 2024-01-01T00:00:00.000Z.
        type_ (AssetTypeEnum | Unset): Asset type
        updated_after (datetime.datetime | Unset): Filter by update date (after) Example: 2024-01-01T00:00:00.000Z.
        updated_before (datetime.datetime | Unset): Filter by update date (before) Example: 2024-01-01T00:00:00.000Z.
        visibility (AssetVisibility | Unset): Asset visibility
        with_deleted (bool | Unset): Include deleted assets
        with_exif (bool | Unset): Include EXIF data in response
        with_people (bool | Unset): Include people data in response
        with_stacked (bool | Unset): Include stacked assets
    """

    album_ids: list[UUID] | Unset = UNSET
    checksum: str | Unset = UNSET
    city: None | str | Unset = UNSET
    country: None | str | Unset = UNSET
    created_after: datetime.datetime | Unset = UNSET
    created_before: datetime.datetime | Unset = UNSET
    cursor: str | Unset = UNSET
    description: str | Unset = UNSET
    encoded_video_path: str | Unset = UNSET
    filter_: SearchFilter | Unset = UNSET
    id: UUID | Unset = UNSET
    is_encoded: bool | Unset = UNSET
    is_favorite: bool | Unset = UNSET
    is_motion: bool | Unset = UNSET
    is_not_in_album: bool | Unset = UNSET
    is_offline: bool | Unset = UNSET
    lens_model: None | str | Unset = UNSET
    library_id: None | Unset | UUID = UNSET
    make: None | str | Unset = UNSET
    model: None | str | Unset = UNSET
    ocr: str | Unset = UNSET
    order: AssetOrder | Unset = UNSET
    order_by: SearchOrder | Unset = UNSET
    original_file_name: str | Unset = UNSET
    original_path: str | Unset = UNSET
    page: int | Unset = UNSET
    person_ids: list[UUID] | Unset = UNSET
    preview_path: str | Unset = UNSET
    rating: int | None | Unset = UNSET
    size: int | Unset = 250
    state: None | str | Unset = UNSET
    tag_ids: list[UUID] | None | Unset = UNSET
    taken_after: datetime.datetime | Unset = UNSET
    taken_before: datetime.datetime | Unset = UNSET
    thumbnail_path: str | Unset = UNSET
    trashed_after: datetime.datetime | Unset = UNSET
    trashed_before: datetime.datetime | Unset = UNSET
    type_: AssetTypeEnum | Unset = UNSET
    updated_after: datetime.datetime | Unset = UNSET
    updated_before: datetime.datetime | Unset = UNSET
    visibility: AssetVisibility | Unset = UNSET
    with_deleted: bool | Unset = UNSET
    with_exif: bool | Unset = UNSET
    with_people: bool | Unset = UNSET
    with_stacked: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        album_ids: list[str] | Unset = UNSET
        if not isinstance(self.album_ids, Unset):
            album_ids = []
            for album_ids_item_data in self.album_ids:
                album_ids_item = str(album_ids_item_data)
                album_ids.append(album_ids_item)

        checksum = self.checksum

        city: None | str | Unset
        if isinstance(self.city, Unset):
            city = UNSET
        else:
            city = self.city

        country: None | str | Unset
        if isinstance(self.country, Unset):
            country = UNSET
        else:
            country = self.country

        created_after: str | Unset = UNSET
        if not isinstance(self.created_after, Unset):
            created_after = self.created_after.isoformat()

        created_before: str | Unset = UNSET
        if not isinstance(self.created_before, Unset):
            created_before = self.created_before.isoformat()

        cursor = self.cursor

        description = self.description

        encoded_video_path = self.encoded_video_path

        filter_: dict[str, Any] | Unset = UNSET
        if not isinstance(self.filter_, Unset):
            filter_ = self.filter_.to_dict()

        id: str | Unset = UNSET
        if not isinstance(self.id, Unset):
            id = str(self.id)

        is_encoded = self.is_encoded

        is_favorite = self.is_favorite

        is_motion = self.is_motion

        is_not_in_album = self.is_not_in_album

        is_offline = self.is_offline

        lens_model: None | str | Unset
        if isinstance(self.lens_model, Unset):
            lens_model = UNSET
        else:
            lens_model = self.lens_model

        library_id: None | str | Unset
        if isinstance(self.library_id, Unset):
            library_id = UNSET
        elif isinstance(self.library_id, UUID):
            library_id = str(self.library_id)
        else:
            library_id = self.library_id

        make: None | str | Unset
        if isinstance(self.make, Unset):
            make = UNSET
        else:
            make = self.make

        model: None | str | Unset
        if isinstance(self.model, Unset):
            model = UNSET
        else:
            model = self.model

        ocr = self.ocr

        order: str | Unset = UNSET
        if not isinstance(self.order, Unset):
            order = self.order.value

        order_by: dict[str, Any] | Unset = UNSET
        if not isinstance(self.order_by, Unset):
            order_by = self.order_by.to_dict()

        original_file_name = self.original_file_name

        original_path = self.original_path

        page = self.page

        person_ids: list[str] | Unset = UNSET
        if not isinstance(self.person_ids, Unset):
            person_ids = []
            for person_ids_item_data in self.person_ids:
                person_ids_item = str(person_ids_item_data)
                person_ids.append(person_ids_item)

        preview_path = self.preview_path

        rating: int | None | Unset
        if isinstance(self.rating, Unset):
            rating = UNSET
        else:
            rating = self.rating

        size = self.size

        state: None | str | Unset
        if isinstance(self.state, Unset):
            state = UNSET
        else:
            state = self.state

        tag_ids: list[str] | None | Unset
        if isinstance(self.tag_ids, Unset):
            tag_ids = UNSET
        elif isinstance(self.tag_ids, list):
            tag_ids = []
            for tag_ids_type_0_item_data in self.tag_ids:
                tag_ids_type_0_item = str(tag_ids_type_0_item_data)
                tag_ids.append(tag_ids_type_0_item)

        else:
            tag_ids = self.tag_ids

        taken_after: str | Unset = UNSET
        if not isinstance(self.taken_after, Unset):
            taken_after = self.taken_after.isoformat()

        taken_before: str | Unset = UNSET
        if not isinstance(self.taken_before, Unset):
            taken_before = self.taken_before.isoformat()

        thumbnail_path = self.thumbnail_path

        trashed_after: str | Unset = UNSET
        if not isinstance(self.trashed_after, Unset):
            trashed_after = self.trashed_after.isoformat()

        trashed_before: str | Unset = UNSET
        if not isinstance(self.trashed_before, Unset):
            trashed_before = self.trashed_before.isoformat()

        type_: str | Unset = UNSET
        if not isinstance(self.type_, Unset):
            type_ = self.type_.value

        updated_after: str | Unset = UNSET
        if not isinstance(self.updated_after, Unset):
            updated_after = self.updated_after.isoformat()

        updated_before: str | Unset = UNSET
        if not isinstance(self.updated_before, Unset):
            updated_before = self.updated_before.isoformat()

        visibility: str | Unset = UNSET
        if not isinstance(self.visibility, Unset):
            visibility = self.visibility.value

        with_deleted = self.with_deleted

        with_exif = self.with_exif

        with_people = self.with_people

        with_stacked = self.with_stacked

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if album_ids is not UNSET:
            field_dict["albumIds"] = album_ids
        if checksum is not UNSET:
            field_dict["checksum"] = checksum
        if city is not UNSET:
            field_dict["city"] = city
        if country is not UNSET:
            field_dict["country"] = country
        if created_after is not UNSET:
            field_dict["createdAfter"] = created_after
        if created_before is not UNSET:
            field_dict["createdBefore"] = created_before
        if cursor is not UNSET:
            field_dict["cursor"] = cursor
        if description is not UNSET:
            field_dict["description"] = description
        if encoded_video_path is not UNSET:
            field_dict["encodedVideoPath"] = encoded_video_path
        if filter_ is not UNSET:
            field_dict["filter"] = filter_
        if id is not UNSET:
            field_dict["id"] = id
        if is_encoded is not UNSET:
            field_dict["isEncoded"] = is_encoded
        if is_favorite is not UNSET:
            field_dict["isFavorite"] = is_favorite
        if is_motion is not UNSET:
            field_dict["isMotion"] = is_motion
        if is_not_in_album is not UNSET:
            field_dict["isNotInAlbum"] = is_not_in_album
        if is_offline is not UNSET:
            field_dict["isOffline"] = is_offline
        if lens_model is not UNSET:
            field_dict["lensModel"] = lens_model
        if library_id is not UNSET:
            field_dict["libraryId"] = library_id
        if make is not UNSET:
            field_dict["make"] = make
        if model is not UNSET:
            field_dict["model"] = model
        if ocr is not UNSET:
            field_dict["ocr"] = ocr
        if order is not UNSET:
            field_dict["order"] = order
        if order_by is not UNSET:
            field_dict["orderBy"] = order_by
        if original_file_name is not UNSET:
            field_dict["originalFileName"] = original_file_name
        if original_path is not UNSET:
            field_dict["originalPath"] = original_path
        if page is not UNSET:
            field_dict["page"] = page
        if person_ids is not UNSET:
            field_dict["personIds"] = person_ids
        if preview_path is not UNSET:
            field_dict["previewPath"] = preview_path
        if rating is not UNSET:
            field_dict["rating"] = rating
        if size is not UNSET:
            field_dict["size"] = size
        if state is not UNSET:
            field_dict["state"] = state
        if tag_ids is not UNSET:
            field_dict["tagIds"] = tag_ids
        if taken_after is not UNSET:
            field_dict["takenAfter"] = taken_after
        if taken_before is not UNSET:
            field_dict["takenBefore"] = taken_before
        if thumbnail_path is not UNSET:
            field_dict["thumbnailPath"] = thumbnail_path
        if trashed_after is not UNSET:
            field_dict["trashedAfter"] = trashed_after
        if trashed_before is not UNSET:
            field_dict["trashedBefore"] = trashed_before
        if type_ is not UNSET:
            field_dict["type"] = type_
        if updated_after is not UNSET:
            field_dict["updatedAfter"] = updated_after
        if updated_before is not UNSET:
            field_dict["updatedBefore"] = updated_before
        if visibility is not UNSET:
            field_dict["visibility"] = visibility
        if with_deleted is not UNSET:
            field_dict["withDeleted"] = with_deleted
        if with_exif is not UNSET:
            field_dict["withExif"] = with_exif
        if with_people is not UNSET:
            field_dict["withPeople"] = with_people
        if with_stacked is not UNSET:
            field_dict["withStacked"] = with_stacked

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.search_filter import SearchFilter  # noqa: PLC0415
        from ..models.search_order import SearchOrder  # noqa: PLC0415

        d = dict(src_dict)
        _album_ids = d.pop("albumIds", UNSET)
        album_ids: list[UUID] | Unset = UNSET
        if _album_ids is not UNSET:
            album_ids = []
            for album_ids_item_data in _album_ids:
                album_ids_item = UUID(album_ids_item_data)

                album_ids.append(album_ids_item)

        checksum = d.pop("checksum", UNSET)

        def _parse_city(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        city = _parse_city(d.pop("city", UNSET))

        def _parse_country(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        country = _parse_country(d.pop("country", UNSET))

        _created_after = d.pop("createdAfter", UNSET)
        created_after: datetime.datetime | Unset
        if isinstance(_created_after, Unset):
            created_after = UNSET
        else:
            created_after = datetime.datetime.fromisoformat(_created_after)

        _created_before = d.pop("createdBefore", UNSET)
        created_before: datetime.datetime | Unset
        if isinstance(_created_before, Unset):
            created_before = UNSET
        else:
            created_before = datetime.datetime.fromisoformat(_created_before)

        cursor = d.pop("cursor", UNSET)

        description = d.pop("description", UNSET)

        encoded_video_path = d.pop("encodedVideoPath", UNSET)

        _filter_ = d.pop("filter", UNSET)
        filter_: SearchFilter | Unset
        if isinstance(_filter_, Unset):
            filter_ = UNSET
        else:
            filter_ = SearchFilter.from_dict(_filter_)

        _id = d.pop("id", UNSET)
        id: UUID | Unset
        if isinstance(_id, Unset):
            id = UNSET
        else:
            id = UUID(_id)

        is_encoded = d.pop("isEncoded", UNSET)

        is_favorite = d.pop("isFavorite", UNSET)

        is_motion = d.pop("isMotion", UNSET)

        is_not_in_album = d.pop("isNotInAlbum", UNSET)

        is_offline = d.pop("isOffline", UNSET)

        def _parse_lens_model(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        lens_model = _parse_lens_model(d.pop("lensModel", UNSET))

        def _parse_library_id(data: object) -> None | Unset | UUID:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                library_id_type_0 = UUID(data)

                return library_id_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(None | Unset | UUID, data)

        library_id = _parse_library_id(d.pop("libraryId", UNSET))

        def _parse_make(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        make = _parse_make(d.pop("make", UNSET))

        def _parse_model(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        model = _parse_model(d.pop("model", UNSET))

        ocr = d.pop("ocr", UNSET)

        _order = d.pop("order", UNSET)
        order: AssetOrder | Unset
        if isinstance(_order, Unset):
            order = UNSET
        else:
            order = AssetOrder(_order)

        _order_by = d.pop("orderBy", UNSET)
        order_by: SearchOrder | Unset
        if isinstance(_order_by, Unset):
            order_by = UNSET
        else:
            order_by = SearchOrder.from_dict(_order_by)

        original_file_name = d.pop("originalFileName", UNSET)

        original_path = d.pop("originalPath", UNSET)

        page = d.pop("page", UNSET)

        _person_ids = d.pop("personIds", UNSET)
        person_ids: list[UUID] | Unset = UNSET
        if _person_ids is not UNSET:
            person_ids = []
            for person_ids_item_data in _person_ids:
                person_ids_item = UUID(person_ids_item_data)

                person_ids.append(person_ids_item)

        preview_path = d.pop("previewPath", UNSET)

        def _parse_rating(data: object) -> int | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(int | None | Unset, data)

        rating = _parse_rating(d.pop("rating", UNSET))

        size = d.pop("size", UNSET)

        def _parse_state(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        state = _parse_state(d.pop("state", UNSET))

        def _parse_tag_ids(data: object) -> list[UUID] | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, list):
                    raise TypeError()
                tag_ids_type_0 = []
                _tag_ids_type_0 = data
                for tag_ids_type_0_item_data in _tag_ids_type_0:
                    tag_ids_type_0_item = UUID(tag_ids_type_0_item_data)

                    tag_ids_type_0.append(tag_ids_type_0_item)

                return tag_ids_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(list[UUID] | None | Unset, data)

        tag_ids = _parse_tag_ids(d.pop("tagIds", UNSET))

        _taken_after = d.pop("takenAfter", UNSET)
        taken_after: datetime.datetime | Unset
        if isinstance(_taken_after, Unset):
            taken_after = UNSET
        else:
            taken_after = datetime.datetime.fromisoformat(_taken_after)

        _taken_before = d.pop("takenBefore", UNSET)
        taken_before: datetime.datetime | Unset
        if isinstance(_taken_before, Unset):
            taken_before = UNSET
        else:
            taken_before = datetime.datetime.fromisoformat(_taken_before)

        thumbnail_path = d.pop("thumbnailPath", UNSET)

        _trashed_after = d.pop("trashedAfter", UNSET)
        trashed_after: datetime.datetime | Unset
        if isinstance(_trashed_after, Unset):
            trashed_after = UNSET
        else:
            trashed_after = datetime.datetime.fromisoformat(_trashed_after)

        _trashed_before = d.pop("trashedBefore", UNSET)
        trashed_before: datetime.datetime | Unset
        if isinstance(_trashed_before, Unset):
            trashed_before = UNSET
        else:
            trashed_before = datetime.datetime.fromisoformat(_trashed_before)

        _type_ = d.pop("type", UNSET)
        type_: AssetTypeEnum | Unset
        if isinstance(_type_, Unset):
            type_ = UNSET
        else:
            type_ = AssetTypeEnum(_type_)

        _updated_after = d.pop("updatedAfter", UNSET)
        updated_after: datetime.datetime | Unset
        if isinstance(_updated_after, Unset):
            updated_after = UNSET
        else:
            updated_after = datetime.datetime.fromisoformat(_updated_after)

        _updated_before = d.pop("updatedBefore", UNSET)
        updated_before: datetime.datetime | Unset
        if isinstance(_updated_before, Unset):
            updated_before = UNSET
        else:
            updated_before = datetime.datetime.fromisoformat(_updated_before)

        _visibility = d.pop("visibility", UNSET)
        visibility: AssetVisibility | Unset
        if isinstance(_visibility, Unset):
            visibility = UNSET
        else:
            visibility = AssetVisibility(_visibility)

        with_deleted = d.pop("withDeleted", UNSET)

        with_exif = d.pop("withExif", UNSET)

        with_people = d.pop("withPeople", UNSET)

        with_stacked = d.pop("withStacked", UNSET)

        metadata_search_dto = cls(
            album_ids=album_ids,
            checksum=checksum,
            city=city,
            country=country,
            created_after=created_after,
            created_before=created_before,
            cursor=cursor,
            description=description,
            encoded_video_path=encoded_video_path,
            filter_=filter_,
            id=id,
            is_encoded=is_encoded,
            is_favorite=is_favorite,
            is_motion=is_motion,
            is_not_in_album=is_not_in_album,
            is_offline=is_offline,
            lens_model=lens_model,
            library_id=library_id,
            make=make,
            model=model,
            ocr=ocr,
            order=order,
            order_by=order_by,
            original_file_name=original_file_name,
            original_path=original_path,
            page=page,
            person_ids=person_ids,
            preview_path=preview_path,
            rating=rating,
            size=size,
            state=state,
            tag_ids=tag_ids,
            taken_after=taken_after,
            taken_before=taken_before,
            thumbnail_path=thumbnail_path,
            trashed_after=trashed_after,
            trashed_before=trashed_before,
            type_=type_,
            updated_after=updated_after,
            updated_before=updated_before,
            visibility=visibility,
            with_deleted=with_deleted,
            with_exif=with_exif,
            with_people=with_people,
            with_stacked=with_stacked,
        )

        metadata_search_dto.additional_properties = d
        return metadata_search_dto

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
