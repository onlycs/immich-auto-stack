from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.bool_filter import BoolFilter
    from ..models.date_filter import DateFilter
    from ..models.date_filter_nullable import DateFilterNullable
    from ..models.enum_filter_asset_type import EnumFilterAssetType
    from ..models.enum_filter_asset_visibility import EnumFilterAssetVisibility
    from ..models.id_filter import IdFilter
    from ..models.id_filter_nullable import IdFilterNullable
    from ..models.ids_filter import IdsFilter
    from ..models.number_filter import NumberFilter
    from ..models.number_filter_nullable import NumberFilterNullable
    from ..models.search_filter_branch import SearchFilterBranch
    from ..models.string_filter import StringFilter
    from ..models.string_filter_nullable import StringFilterNullable
    from ..models.string_pattern_filter import StringPatternFilter
    from ..models.string_similarity_filter import StringSimilarityFilter


T = TypeVar("T", bound="SearchFilter")


@_attrs_define
class SearchFilter:
    """
    Attributes:
        album_ids (IdsFilter | Unset):
        checksum (StringFilter | Unset):
        city (StringFilterNullable | Unset):
        country (StringFilterNullable | Unset):
        created_at (DateFilter | Unset):
        description (StringPatternFilter | Unset):
        encoded_video_path (StringFilter | Unset):
        file_size_in_bytes (NumberFilter | Unset):
        has_albums (BoolFilter | Unset):
        has_people (BoolFilter | Unset):
        has_tags (BoolFilter | Unset):
        id (IdFilter | Unset):
        is_encoded (BoolFilter | Unset):
        is_favorite (BoolFilter | Unset):
        is_motion (BoolFilter | Unset):
        is_offline (BoolFilter | Unset):
        lens_model (StringFilterNullable | Unset):
        library_id (IdFilterNullable | Unset):
        make (StringFilterNullable | Unset):
        model (StringFilterNullable | Unset):
        ocr (StringSimilarityFilter | Unset):
        or_ (list[SearchFilterBranch] | Unset):
        original_file_name (StringPatternFilter | Unset):
        original_path (StringPatternFilter | Unset):
        person_ids (IdsFilter | Unset):
        rating (NumberFilterNullable | Unset):
        state (StringFilterNullable | Unset):
        tag_ids (IdsFilter | Unset):
        taken_at (DateFilter | Unset):
        trashed_at (DateFilterNullable | Unset):
        type_ (EnumFilterAssetType | Unset):
        updated_at (DateFilter | Unset):
        visibility (EnumFilterAssetVisibility | Unset):
    """

    album_ids: IdsFilter | Unset = UNSET
    checksum: StringFilter | Unset = UNSET
    city: StringFilterNullable | Unset = UNSET
    country: StringFilterNullable | Unset = UNSET
    created_at: DateFilter | Unset = UNSET
    description: StringPatternFilter | Unset = UNSET
    encoded_video_path: StringFilter | Unset = UNSET
    file_size_in_bytes: NumberFilter | Unset = UNSET
    has_albums: BoolFilter | Unset = UNSET
    has_people: BoolFilter | Unset = UNSET
    has_tags: BoolFilter | Unset = UNSET
    id: IdFilter | Unset = UNSET
    is_encoded: BoolFilter | Unset = UNSET
    is_favorite: BoolFilter | Unset = UNSET
    is_motion: BoolFilter | Unset = UNSET
    is_offline: BoolFilter | Unset = UNSET
    lens_model: StringFilterNullable | Unset = UNSET
    library_id: IdFilterNullable | Unset = UNSET
    make: StringFilterNullable | Unset = UNSET
    model: StringFilterNullable | Unset = UNSET
    ocr: StringSimilarityFilter | Unset = UNSET
    or_: list[SearchFilterBranch] | Unset = UNSET
    original_file_name: StringPatternFilter | Unset = UNSET
    original_path: StringPatternFilter | Unset = UNSET
    person_ids: IdsFilter | Unset = UNSET
    rating: NumberFilterNullable | Unset = UNSET
    state: StringFilterNullable | Unset = UNSET
    tag_ids: IdsFilter | Unset = UNSET
    taken_at: DateFilter | Unset = UNSET
    trashed_at: DateFilterNullable | Unset = UNSET
    type_: EnumFilterAssetType | Unset = UNSET
    updated_at: DateFilter | Unset = UNSET
    visibility: EnumFilterAssetVisibility | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        album_ids: dict[str, Any] | Unset = UNSET
        if not isinstance(self.album_ids, Unset):
            album_ids = self.album_ids.to_dict()

        checksum: dict[str, Any] | Unset = UNSET
        if not isinstance(self.checksum, Unset):
            checksum = self.checksum.to_dict()

        city: dict[str, Any] | Unset = UNSET
        if not isinstance(self.city, Unset):
            city = self.city.to_dict()

        country: dict[str, Any] | Unset = UNSET
        if not isinstance(self.country, Unset):
            country = self.country.to_dict()

        created_at: dict[str, Any] | Unset = UNSET
        if not isinstance(self.created_at, Unset):
            created_at = self.created_at.to_dict()

        description: dict[str, Any] | Unset = UNSET
        if not isinstance(self.description, Unset):
            description = self.description.to_dict()

        encoded_video_path: dict[str, Any] | Unset = UNSET
        if not isinstance(self.encoded_video_path, Unset):
            encoded_video_path = self.encoded_video_path.to_dict()

        file_size_in_bytes: dict[str, Any] | Unset = UNSET
        if not isinstance(self.file_size_in_bytes, Unset):
            file_size_in_bytes = self.file_size_in_bytes.to_dict()

        has_albums: dict[str, Any] | Unset = UNSET
        if not isinstance(self.has_albums, Unset):
            has_albums = self.has_albums.to_dict()

        has_people: dict[str, Any] | Unset = UNSET
        if not isinstance(self.has_people, Unset):
            has_people = self.has_people.to_dict()

        has_tags: dict[str, Any] | Unset = UNSET
        if not isinstance(self.has_tags, Unset):
            has_tags = self.has_tags.to_dict()

        id: dict[str, Any] | Unset = UNSET
        if not isinstance(self.id, Unset):
            id = self.id.to_dict()

        is_encoded: dict[str, Any] | Unset = UNSET
        if not isinstance(self.is_encoded, Unset):
            is_encoded = self.is_encoded.to_dict()

        is_favorite: dict[str, Any] | Unset = UNSET
        if not isinstance(self.is_favorite, Unset):
            is_favorite = self.is_favorite.to_dict()

        is_motion: dict[str, Any] | Unset = UNSET
        if not isinstance(self.is_motion, Unset):
            is_motion = self.is_motion.to_dict()

        is_offline: dict[str, Any] | Unset = UNSET
        if not isinstance(self.is_offline, Unset):
            is_offline = self.is_offline.to_dict()

        lens_model: dict[str, Any] | Unset = UNSET
        if not isinstance(self.lens_model, Unset):
            lens_model = self.lens_model.to_dict()

        library_id: dict[str, Any] | Unset = UNSET
        if not isinstance(self.library_id, Unset):
            library_id = self.library_id.to_dict()

        make: dict[str, Any] | Unset = UNSET
        if not isinstance(self.make, Unset):
            make = self.make.to_dict()

        model: dict[str, Any] | Unset = UNSET
        if not isinstance(self.model, Unset):
            model = self.model.to_dict()

        ocr: dict[str, Any] | Unset = UNSET
        if not isinstance(self.ocr, Unset):
            ocr = self.ocr.to_dict()

        or_: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.or_, Unset):
            or_ = []
            for or_item_data in self.or_:
                or_item = or_item_data.to_dict()
                or_.append(or_item)

        original_file_name: dict[str, Any] | Unset = UNSET
        if not isinstance(self.original_file_name, Unset):
            original_file_name = self.original_file_name.to_dict()

        original_path: dict[str, Any] | Unset = UNSET
        if not isinstance(self.original_path, Unset):
            original_path = self.original_path.to_dict()

        person_ids: dict[str, Any] | Unset = UNSET
        if not isinstance(self.person_ids, Unset):
            person_ids = self.person_ids.to_dict()

        rating: dict[str, Any] | Unset = UNSET
        if not isinstance(self.rating, Unset):
            rating = self.rating.to_dict()

        state: dict[str, Any] | Unset = UNSET
        if not isinstance(self.state, Unset):
            state = self.state.to_dict()

        tag_ids: dict[str, Any] | Unset = UNSET
        if not isinstance(self.tag_ids, Unset):
            tag_ids = self.tag_ids.to_dict()

        taken_at: dict[str, Any] | Unset = UNSET
        if not isinstance(self.taken_at, Unset):
            taken_at = self.taken_at.to_dict()

        trashed_at: dict[str, Any] | Unset = UNSET
        if not isinstance(self.trashed_at, Unset):
            trashed_at = self.trashed_at.to_dict()

        type_: dict[str, Any] | Unset = UNSET
        if not isinstance(self.type_, Unset):
            type_ = self.type_.to_dict()

        updated_at: dict[str, Any] | Unset = UNSET
        if not isinstance(self.updated_at, Unset):
            updated_at = self.updated_at.to_dict()

        visibility: dict[str, Any] | Unset = UNSET
        if not isinstance(self.visibility, Unset):
            visibility = self.visibility.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if album_ids is not UNSET:
            field_dict["albumIds"] = album_ids
        if checksum is not UNSET:
            field_dict["checksum"] = checksum
        if city is not UNSET:
            field_dict["city"] = city
        if country is not UNSET:
            field_dict["country"] = country
        if created_at is not UNSET:
            field_dict["createdAt"] = created_at
        if description is not UNSET:
            field_dict["description"] = description
        if encoded_video_path is not UNSET:
            field_dict["encodedVideoPath"] = encoded_video_path
        if file_size_in_bytes is not UNSET:
            field_dict["fileSizeInBytes"] = file_size_in_bytes
        if has_albums is not UNSET:
            field_dict["hasAlbums"] = has_albums
        if has_people is not UNSET:
            field_dict["hasPeople"] = has_people
        if has_tags is not UNSET:
            field_dict["hasTags"] = has_tags
        if id is not UNSET:
            field_dict["id"] = id
        if is_encoded is not UNSET:
            field_dict["isEncoded"] = is_encoded
        if is_favorite is not UNSET:
            field_dict["isFavorite"] = is_favorite
        if is_motion is not UNSET:
            field_dict["isMotion"] = is_motion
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
        if or_ is not UNSET:
            field_dict["or"] = or_
        if original_file_name is not UNSET:
            field_dict["originalFileName"] = original_file_name
        if original_path is not UNSET:
            field_dict["originalPath"] = original_path
        if person_ids is not UNSET:
            field_dict["personIds"] = person_ids
        if rating is not UNSET:
            field_dict["rating"] = rating
        if state is not UNSET:
            field_dict["state"] = state
        if tag_ids is not UNSET:
            field_dict["tagIds"] = tag_ids
        if taken_at is not UNSET:
            field_dict["takenAt"] = taken_at
        if trashed_at is not UNSET:
            field_dict["trashedAt"] = trashed_at
        if type_ is not UNSET:
            field_dict["type"] = type_
        if updated_at is not UNSET:
            field_dict["updatedAt"] = updated_at
        if visibility is not UNSET:
            field_dict["visibility"] = visibility

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.bool_filter import BoolFilter  # noqa: PLC0415
        from ..models.date_filter import DateFilter  # noqa: PLC0415
        from ..models.date_filter_nullable import DateFilterNullable  # noqa: PLC0415
        from ..models.enum_filter_asset_type import EnumFilterAssetType  # noqa: PLC0415
        from ..models.enum_filter_asset_visibility import EnumFilterAssetVisibility  # noqa: PLC0415
        from ..models.id_filter import IdFilter  # noqa: PLC0415
        from ..models.id_filter_nullable import IdFilterNullable  # noqa: PLC0415
        from ..models.ids_filter import IdsFilter  # noqa: PLC0415
        from ..models.number_filter import NumberFilter  # noqa: PLC0415
        from ..models.number_filter_nullable import NumberFilterNullable  # noqa: PLC0415
        from ..models.search_filter_branch import SearchFilterBranch  # noqa: PLC0415
        from ..models.string_filter import StringFilter  # noqa: PLC0415
        from ..models.string_filter_nullable import StringFilterNullable  # noqa: PLC0415
        from ..models.string_pattern_filter import StringPatternFilter  # noqa: PLC0415
        from ..models.string_similarity_filter import StringSimilarityFilter  # noqa: PLC0415

        d = dict(src_dict)
        _album_ids = d.pop("albumIds", UNSET)
        album_ids: IdsFilter | Unset
        if isinstance(_album_ids, Unset):
            album_ids = UNSET
        else:
            album_ids = IdsFilter.from_dict(_album_ids)

        _checksum = d.pop("checksum", UNSET)
        checksum: StringFilter | Unset
        if isinstance(_checksum, Unset):
            checksum = UNSET
        else:
            checksum = StringFilter.from_dict(_checksum)

        _city = d.pop("city", UNSET)
        city: StringFilterNullable | Unset
        if isinstance(_city, Unset):
            city = UNSET
        else:
            city = StringFilterNullable.from_dict(_city)

        _country = d.pop("country", UNSET)
        country: StringFilterNullable | Unset
        if isinstance(_country, Unset):
            country = UNSET
        else:
            country = StringFilterNullable.from_dict(_country)

        _created_at = d.pop("createdAt", UNSET)
        created_at: DateFilter | Unset
        if isinstance(_created_at, Unset):
            created_at = UNSET
        else:
            created_at = DateFilter.from_dict(_created_at)

        _description = d.pop("description", UNSET)
        description: StringPatternFilter | Unset
        if isinstance(_description, Unset):
            description = UNSET
        else:
            description = StringPatternFilter.from_dict(_description)

        _encoded_video_path = d.pop("encodedVideoPath", UNSET)
        encoded_video_path: StringFilter | Unset
        if isinstance(_encoded_video_path, Unset):
            encoded_video_path = UNSET
        else:
            encoded_video_path = StringFilter.from_dict(_encoded_video_path)

        _file_size_in_bytes = d.pop("fileSizeInBytes", UNSET)
        file_size_in_bytes: NumberFilter | Unset
        if isinstance(_file_size_in_bytes, Unset):
            file_size_in_bytes = UNSET
        else:
            file_size_in_bytes = NumberFilter.from_dict(_file_size_in_bytes)

        _has_albums = d.pop("hasAlbums", UNSET)
        has_albums: BoolFilter | Unset
        if isinstance(_has_albums, Unset):
            has_albums = UNSET
        else:
            has_albums = BoolFilter.from_dict(_has_albums)

        _has_people = d.pop("hasPeople", UNSET)
        has_people: BoolFilter | Unset
        if isinstance(_has_people, Unset):
            has_people = UNSET
        else:
            has_people = BoolFilter.from_dict(_has_people)

        _has_tags = d.pop("hasTags", UNSET)
        has_tags: BoolFilter | Unset
        if isinstance(_has_tags, Unset):
            has_tags = UNSET
        else:
            has_tags = BoolFilter.from_dict(_has_tags)

        _id = d.pop("id", UNSET)
        id: IdFilter | Unset
        if isinstance(_id, Unset):
            id = UNSET
        else:
            id = IdFilter.from_dict(_id)

        _is_encoded = d.pop("isEncoded", UNSET)
        is_encoded: BoolFilter | Unset
        if isinstance(_is_encoded, Unset):
            is_encoded = UNSET
        else:
            is_encoded = BoolFilter.from_dict(_is_encoded)

        _is_favorite = d.pop("isFavorite", UNSET)
        is_favorite: BoolFilter | Unset
        if isinstance(_is_favorite, Unset):
            is_favorite = UNSET
        else:
            is_favorite = BoolFilter.from_dict(_is_favorite)

        _is_motion = d.pop("isMotion", UNSET)
        is_motion: BoolFilter | Unset
        if isinstance(_is_motion, Unset):
            is_motion = UNSET
        else:
            is_motion = BoolFilter.from_dict(_is_motion)

        _is_offline = d.pop("isOffline", UNSET)
        is_offline: BoolFilter | Unset
        if isinstance(_is_offline, Unset):
            is_offline = UNSET
        else:
            is_offline = BoolFilter.from_dict(_is_offline)

        _lens_model = d.pop("lensModel", UNSET)
        lens_model: StringFilterNullable | Unset
        if isinstance(_lens_model, Unset):
            lens_model = UNSET
        else:
            lens_model = StringFilterNullable.from_dict(_lens_model)

        _library_id = d.pop("libraryId", UNSET)
        library_id: IdFilterNullable | Unset
        if isinstance(_library_id, Unset):
            library_id = UNSET
        else:
            library_id = IdFilterNullable.from_dict(_library_id)

        _make = d.pop("make", UNSET)
        make: StringFilterNullable | Unset
        if isinstance(_make, Unset):
            make = UNSET
        else:
            make = StringFilterNullable.from_dict(_make)

        _model = d.pop("model", UNSET)
        model: StringFilterNullable | Unset
        if isinstance(_model, Unset):
            model = UNSET
        else:
            model = StringFilterNullable.from_dict(_model)

        _ocr = d.pop("ocr", UNSET)
        ocr: StringSimilarityFilter | Unset
        if isinstance(_ocr, Unset):
            ocr = UNSET
        else:
            ocr = StringSimilarityFilter.from_dict(_ocr)

        _or_ = d.pop("or", UNSET)
        or_: list[SearchFilterBranch] | Unset = UNSET
        if _or_ is not UNSET:
            or_ = []
            for or_item_data in _or_:
                or_item = SearchFilterBranch.from_dict(or_item_data)

                or_.append(or_item)

        _original_file_name = d.pop("originalFileName", UNSET)
        original_file_name: StringPatternFilter | Unset
        if isinstance(_original_file_name, Unset):
            original_file_name = UNSET
        else:
            original_file_name = StringPatternFilter.from_dict(_original_file_name)

        _original_path = d.pop("originalPath", UNSET)
        original_path: StringPatternFilter | Unset
        if isinstance(_original_path, Unset):
            original_path = UNSET
        else:
            original_path = StringPatternFilter.from_dict(_original_path)

        _person_ids = d.pop("personIds", UNSET)
        person_ids: IdsFilter | Unset
        if isinstance(_person_ids, Unset):
            person_ids = UNSET
        else:
            person_ids = IdsFilter.from_dict(_person_ids)

        _rating = d.pop("rating", UNSET)
        rating: NumberFilterNullable | Unset
        if isinstance(_rating, Unset):
            rating = UNSET
        else:
            rating = NumberFilterNullable.from_dict(_rating)

        _state = d.pop("state", UNSET)
        state: StringFilterNullable | Unset
        if isinstance(_state, Unset):
            state = UNSET
        else:
            state = StringFilterNullable.from_dict(_state)

        _tag_ids = d.pop("tagIds", UNSET)
        tag_ids: IdsFilter | Unset
        if isinstance(_tag_ids, Unset):
            tag_ids = UNSET
        else:
            tag_ids = IdsFilter.from_dict(_tag_ids)

        _taken_at = d.pop("takenAt", UNSET)
        taken_at: DateFilter | Unset
        if isinstance(_taken_at, Unset):
            taken_at = UNSET
        else:
            taken_at = DateFilter.from_dict(_taken_at)

        _trashed_at = d.pop("trashedAt", UNSET)
        trashed_at: DateFilterNullable | Unset
        if isinstance(_trashed_at, Unset):
            trashed_at = UNSET
        else:
            trashed_at = DateFilterNullable.from_dict(_trashed_at)

        _type_ = d.pop("type", UNSET)
        type_: EnumFilterAssetType | Unset
        if isinstance(_type_, Unset):
            type_ = UNSET
        else:
            type_ = EnumFilterAssetType.from_dict(_type_)

        _updated_at = d.pop("updatedAt", UNSET)
        updated_at: DateFilter | Unset
        if isinstance(_updated_at, Unset):
            updated_at = UNSET
        else:
            updated_at = DateFilter.from_dict(_updated_at)

        _visibility = d.pop("visibility", UNSET)
        visibility: EnumFilterAssetVisibility | Unset
        if isinstance(_visibility, Unset):
            visibility = UNSET
        else:
            visibility = EnumFilterAssetVisibility.from_dict(_visibility)

        search_filter = cls(
            album_ids=album_ids,
            checksum=checksum,
            city=city,
            country=country,
            created_at=created_at,
            description=description,
            encoded_video_path=encoded_video_path,
            file_size_in_bytes=file_size_in_bytes,
            has_albums=has_albums,
            has_people=has_people,
            has_tags=has_tags,
            id=id,
            is_encoded=is_encoded,
            is_favorite=is_favorite,
            is_motion=is_motion,
            is_offline=is_offline,
            lens_model=lens_model,
            library_id=library_id,
            make=make,
            model=model,
            ocr=ocr,
            or_=or_,
            original_file_name=original_file_name,
            original_path=original_path,
            person_ids=person_ids,
            rating=rating,
            state=state,
            tag_ids=tag_ids,
            taken_at=taken_at,
            trashed_at=trashed_at,
            type_=type_,
            updated_at=updated_at,
            visibility=visibility,
        )

        return search_filter
