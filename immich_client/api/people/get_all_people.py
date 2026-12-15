from http import HTTPStatus
from typing import Any
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.people_response_dto import PeopleResponseDto
from ...types import UNSET, Response, Unset


def _get_kwargs(
    *,
    closest_asset_id: UUID | Unset = UNSET,
    closest_person_id: UUID | Unset = UNSET,
    is_favorite: bool | Unset = UNSET,
    is_hidden: bool | Unset = UNSET,
    name: str | Unset = UNSET,
    page: int | Unset = 1,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
    size: int | Unset = 500,
    with_hidden: bool | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    json_closest_asset_id: str | Unset = UNSET
    if not isinstance(closest_asset_id, Unset):
        json_closest_asset_id = str(closest_asset_id)
    params["closestAssetId"] = json_closest_asset_id

    json_closest_person_id: str | Unset = UNSET
    if not isinstance(closest_person_id, Unset):
        json_closest_person_id = str(closest_person_id)
    params["closestPersonId"] = json_closest_person_id

    params["isFavorite"] = is_favorite

    params["isHidden"] = is_hidden

    params["name"] = name

    params["page"] = page

    json_shared_by_id: str | Unset = UNSET
    if not isinstance(shared_by_id, Unset):
        json_shared_by_id = str(shared_by_id)
    params["sharedById"] = json_shared_by_id

    json_shared_with_id: str | Unset = UNSET
    if not isinstance(shared_with_id, Unset):
        json_shared_with_id = str(shared_with_id)
    params["sharedWithId"] = json_shared_with_id

    params["size"] = size

    params["withHidden"] = with_hidden

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/people",
        "params": params,
    }

    return _kwargs


def _parse_response(*, client: AuthenticatedClient | Client, response: httpx2.Response) -> PeopleResponseDto | None:
    if response.status_code == 200:
        response_200 = PeopleResponseDto.from_dict(response.json())

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(*, client: AuthenticatedClient | Client, response: httpx2.Response) -> Response[PeopleResponseDto]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    closest_asset_id: UUID | Unset = UNSET,
    closest_person_id: UUID | Unset = UNSET,
    is_favorite: bool | Unset = UNSET,
    is_hidden: bool | Unset = UNSET,
    name: str | Unset = UNSET,
    page: int | Unset = 1,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
    size: int | Unset = 500,
    with_hidden: bool | Unset = UNSET,
) -> Response[PeopleResponseDto]:
    """Get all people

     Retrieve a list of all people.

    Args:
        closest_asset_id (UUID | Unset):
        closest_person_id (UUID | Unset):
        is_favorite (bool | Unset):
        is_hidden (bool | Unset):
        name (str | Unset):
        page (int | Unset):  Default: 1.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):
        size (int | Unset):  Default: 500.
        with_hidden (bool | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[PeopleResponseDto]
    """

    kwargs = _get_kwargs(
        closest_asset_id=closest_asset_id,
        closest_person_id=closest_person_id,
        is_favorite=is_favorite,
        is_hidden=is_hidden,
        name=name,
        page=page,
        shared_by_id=shared_by_id,
        shared_with_id=shared_with_id,
        size=size,
        with_hidden=with_hidden,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    closest_asset_id: UUID | Unset = UNSET,
    closest_person_id: UUID | Unset = UNSET,
    is_favorite: bool | Unset = UNSET,
    is_hidden: bool | Unset = UNSET,
    name: str | Unset = UNSET,
    page: int | Unset = 1,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
    size: int | Unset = 500,
    with_hidden: bool | Unset = UNSET,
) -> PeopleResponseDto | None:
    """Get all people

     Retrieve a list of all people.

    Args:
        closest_asset_id (UUID | Unset):
        closest_person_id (UUID | Unset):
        is_favorite (bool | Unset):
        is_hidden (bool | Unset):
        name (str | Unset):
        page (int | Unset):  Default: 1.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):
        size (int | Unset):  Default: 500.
        with_hidden (bool | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        PeopleResponseDto
    """

    return sync_detailed(
        client=client,
        closest_asset_id=closest_asset_id,
        closest_person_id=closest_person_id,
        is_favorite=is_favorite,
        is_hidden=is_hidden,
        name=name,
        page=page,
        shared_by_id=shared_by_id,
        shared_with_id=shared_with_id,
        size=size,
        with_hidden=with_hidden,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    closest_asset_id: UUID | Unset = UNSET,
    closest_person_id: UUID | Unset = UNSET,
    is_favorite: bool | Unset = UNSET,
    is_hidden: bool | Unset = UNSET,
    name: str | Unset = UNSET,
    page: int | Unset = 1,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
    size: int | Unset = 500,
    with_hidden: bool | Unset = UNSET,
) -> Response[PeopleResponseDto]:
    """Get all people

     Retrieve a list of all people.

    Args:
        closest_asset_id (UUID | Unset):
        closest_person_id (UUID | Unset):
        is_favorite (bool | Unset):
        is_hidden (bool | Unset):
        name (str | Unset):
        page (int | Unset):  Default: 1.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):
        size (int | Unset):  Default: 500.
        with_hidden (bool | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[PeopleResponseDto]
    """

    kwargs = _get_kwargs(
        closest_asset_id=closest_asset_id,
        closest_person_id=closest_person_id,
        is_favorite=is_favorite,
        is_hidden=is_hidden,
        name=name,
        page=page,
        shared_by_id=shared_by_id,
        shared_with_id=shared_with_id,
        size=size,
        with_hidden=with_hidden,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    closest_asset_id: UUID | Unset = UNSET,
    closest_person_id: UUID | Unset = UNSET,
    is_favorite: bool | Unset = UNSET,
    is_hidden: bool | Unset = UNSET,
    name: str | Unset = UNSET,
    page: int | Unset = 1,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
    size: int | Unset = 500,
    with_hidden: bool | Unset = UNSET,
) -> PeopleResponseDto | None:
    """Get all people

     Retrieve a list of all people.

    Args:
        closest_asset_id (UUID | Unset):
        closest_person_id (UUID | Unset):
        is_favorite (bool | Unset):
        is_hidden (bool | Unset):
        name (str | Unset):
        page (int | Unset):  Default: 1.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):
        size (int | Unset):  Default: 500.
        with_hidden (bool | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        PeopleResponseDto
    """

    return (
        await asyncio_detailed(
            client=client,
            closest_asset_id=closest_asset_id,
            closest_person_id=closest_person_id,
            is_favorite=is_favorite,
            is_hidden=is_hidden,
            name=name,
            page=page,
            shared_by_id=shared_by_id,
            shared_with_id=shared_with_id,
            size=size,
            with_hidden=with_hidden,
        )
    ).parsed
