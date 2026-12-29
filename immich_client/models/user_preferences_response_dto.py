from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.albums_response import AlbumsResponse
    from ..models.apprise_notifications_response import AppriseNotificationsResponse
    from ..models.cast_response import CastResponse
    from ..models.download_response import DownloadResponse
    from ..models.email_notifications_response import EmailNotificationsResponse
    from ..models.folders_response import FoldersResponse
    from ..models.memories_response import MemoriesResponse
    from ..models.people_response import PeopleResponse
    from ..models.purchase_response import PurchaseResponse
    from ..models.ratings_response import RatingsResponse
    from ..models.recently_added_response import RecentlyAddedResponse
    from ..models.shared_links_response import SharedLinksResponse
    from ..models.tags_response import TagsResponse


T = TypeVar("T", bound="UserPreferencesResponseDto")


@_attrs_define
class UserPreferencesResponseDto:
    """
    Attributes:
        albums (AlbumsResponse):
        apprise_notifications (AppriseNotificationsResponse):
        cast (CastResponse):
        download (DownloadResponse):
        email_notifications (EmailNotificationsResponse):
        folders (FoldersResponse):
        memories (MemoriesResponse):
        people (PeopleResponse):
        purchase (PurchaseResponse):
        ratings (RatingsResponse):
        recently_added (RecentlyAddedResponse):
        shared_links (SharedLinksResponse):
        tags (TagsResponse):
    """

    albums: AlbumsResponse
    apprise_notifications: AppriseNotificationsResponse
    cast: CastResponse
    download: DownloadResponse
    email_notifications: EmailNotificationsResponse
    folders: FoldersResponse
    memories: MemoriesResponse
    people: PeopleResponse
    purchase: PurchaseResponse
    ratings: RatingsResponse
    recently_added: RecentlyAddedResponse
    shared_links: SharedLinksResponse
    tags: TagsResponse
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        albums = self.albums.to_dict()

        apprise_notifications = self.apprise_notifications.to_dict()

        cast = self.cast.to_dict()

        download = self.download.to_dict()

        email_notifications = self.email_notifications.to_dict()

        folders = self.folders.to_dict()

        memories = self.memories.to_dict()

        people = self.people.to_dict()

        purchase = self.purchase.to_dict()

        ratings = self.ratings.to_dict()

        recently_added = self.recently_added.to_dict()

        shared_links = self.shared_links.to_dict()

        tags = self.tags.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "albums": albums,
                "appriseNotifications": apprise_notifications,
                "cast": cast,
                "download": download,
                "emailNotifications": email_notifications,
                "folders": folders,
                "memories": memories,
                "people": people,
                "purchase": purchase,
                "ratings": ratings,
                "recentlyAdded": recently_added,
                "sharedLinks": shared_links,
                "tags": tags,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.albums_response import AlbumsResponse  # noqa: PLC0415
        from ..models.apprise_notifications_response import AppriseNotificationsResponse  # noqa: PLC0415
        from ..models.cast_response import CastResponse  # noqa: PLC0415
        from ..models.download_response import DownloadResponse  # noqa: PLC0415
        from ..models.email_notifications_response import EmailNotificationsResponse  # noqa: PLC0415
        from ..models.folders_response import FoldersResponse  # noqa: PLC0415
        from ..models.memories_response import MemoriesResponse  # noqa: PLC0415
        from ..models.people_response import PeopleResponse  # noqa: PLC0415
        from ..models.purchase_response import PurchaseResponse  # noqa: PLC0415
        from ..models.ratings_response import RatingsResponse  # noqa: PLC0415
        from ..models.recently_added_response import RecentlyAddedResponse  # noqa: PLC0415
        from ..models.shared_links_response import SharedLinksResponse  # noqa: PLC0415
        from ..models.tags_response import TagsResponse  # noqa: PLC0415

        d = dict(src_dict)
        albums = AlbumsResponse.from_dict(d.pop("albums"))

        apprise_notifications = AppriseNotificationsResponse.from_dict(d.pop("appriseNotifications"))

        cast = CastResponse.from_dict(d.pop("cast"))

        download = DownloadResponse.from_dict(d.pop("download"))

        email_notifications = EmailNotificationsResponse.from_dict(d.pop("emailNotifications"))

        folders = FoldersResponse.from_dict(d.pop("folders"))

        memories = MemoriesResponse.from_dict(d.pop("memories"))

        people = PeopleResponse.from_dict(d.pop("people"))

        purchase = PurchaseResponse.from_dict(d.pop("purchase"))

        ratings = RatingsResponse.from_dict(d.pop("ratings"))

        recently_added = RecentlyAddedResponse.from_dict(d.pop("recentlyAdded"))

        shared_links = SharedLinksResponse.from_dict(d.pop("sharedLinks"))

        tags = TagsResponse.from_dict(d.pop("tags"))

        user_preferences_response_dto = cls(
            albums=albums,
            apprise_notifications=apprise_notifications,
            cast=cast,
            download=download,
            email_notifications=email_notifications,
            folders=folders,
            memories=memories,
            people=people,
            purchase=purchase,
            ratings=ratings,
            recently_added=recently_added,
            shared_links=shared_links,
            tags=tags,
        )

        user_preferences_response_dto.additional_properties = d
        return user_preferences_response_dto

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
