from http import HTTPStatus
from typing import Any
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.person_user_role import PersonUserRole
from ...models.person_users_response_dto_item import PersonUsersResponseDtoItem
from ...models.sharing_direction import SharingDirection
from ...types import UNSET, Response, Unset


def _get_kwargs(
    *,
    direction: SharingDirection | Unset = UNSET,
    person_id: UUID | Unset = UNSET,
    role: PersonUserRole | Unset = UNSET,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    json_direction: str | Unset = UNSET
    if not isinstance(direction, Unset):
        json_direction = direction.value

    params["direction"] = json_direction

    json_person_id: str | Unset = UNSET
    if not isinstance(person_id, Unset):
        json_person_id = str(person_id)
    params["personId"] = json_person_id

    json_role: str | Unset = UNSET
    if not isinstance(role, Unset):
        json_role = role.value

    params["role"] = json_role

    json_shared_by_id: str | Unset = UNSET
    if not isinstance(shared_by_id, Unset):
        json_shared_by_id = str(shared_by_id)
    params["sharedById"] = json_shared_by_id

    json_shared_with_id: str | Unset = UNSET
    if not isinstance(shared_with_id, Unset):
        json_shared_with_id = str(shared_with_id)
    params["sharedWithId"] = json_shared_with_id

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/people/users",
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> list[PersonUsersResponseDtoItem] | None:
    if response.status_code == 200:
        response_200 = []
        _response_200 = response.json()
        for componentsschemas_person_users_response_dto_item_data in _response_200:
            componentsschemas_person_users_response_dto_item = PersonUsersResponseDtoItem.from_dict(
                componentsschemas_person_users_response_dto_item_data
            )

            response_200.append(componentsschemas_person_users_response_dto_item)

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[list[PersonUsersResponseDtoItem]]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    direction: SharingDirection | Unset = UNSET,
    person_id: UUID | Unset = UNSET,
    role: PersonUserRole | Unset = UNSET,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
) -> Response[list[PersonUsersResponseDtoItem]]:
    """Get people access

     Retrieve a list of users and the people to which they have been given access

    Args:
        direction (SharingDirection | Unset): Sharing direction
        person_id (UUID | Unset):
        role (PersonUserRole | Unset): Levels of access for managing people resources on behalf of
            another user.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[PersonUsersResponseDtoItem]]
    """

    kwargs = _get_kwargs(
        direction=direction,
        person_id=person_id,
        role=role,
        shared_by_id=shared_by_id,
        shared_with_id=shared_with_id,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    direction: SharingDirection | Unset = UNSET,
    person_id: UUID | Unset = UNSET,
    role: PersonUserRole | Unset = UNSET,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
) -> list[PersonUsersResponseDtoItem] | None:
    """Get people access

     Retrieve a list of users and the people to which they have been given access

    Args:
        direction (SharingDirection | Unset): Sharing direction
        person_id (UUID | Unset):
        role (PersonUserRole | Unset): Levels of access for managing people resources on behalf of
            another user.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[PersonUsersResponseDtoItem]
    """

    return sync_detailed(
        client=client,
        direction=direction,
        person_id=person_id,
        role=role,
        shared_by_id=shared_by_id,
        shared_with_id=shared_with_id,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    direction: SharingDirection | Unset = UNSET,
    person_id: UUID | Unset = UNSET,
    role: PersonUserRole | Unset = UNSET,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
) -> Response[list[PersonUsersResponseDtoItem]]:
    """Get people access

     Retrieve a list of users and the people to which they have been given access

    Args:
        direction (SharingDirection | Unset): Sharing direction
        person_id (UUID | Unset):
        role (PersonUserRole | Unset): Levels of access for managing people resources on behalf of
            another user.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[PersonUsersResponseDtoItem]]
    """

    kwargs = _get_kwargs(
        direction=direction,
        person_id=person_id,
        role=role,
        shared_by_id=shared_by_id,
        shared_with_id=shared_with_id,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    direction: SharingDirection | Unset = UNSET,
    person_id: UUID | Unset = UNSET,
    role: PersonUserRole | Unset = UNSET,
    shared_by_id: UUID | Unset = UNSET,
    shared_with_id: UUID | Unset = UNSET,
) -> list[PersonUsersResponseDtoItem] | None:
    """Get people access

     Retrieve a list of users and the people to which they have been given access

    Args:
        direction (SharingDirection | Unset): Sharing direction
        person_id (UUID | Unset):
        role (PersonUserRole | Unset): Levels of access for managing people resources on behalf of
            another user.
        shared_by_id (UUID | Unset):
        shared_with_id (UUID | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[PersonUsersResponseDtoItem]
    """

    return (
        await asyncio_detailed(
            client=client,
            direction=direction,
            person_id=person_id,
            role=role,
            shared_by_id=shared_by_id,
            shared_with_id=shared_with_id,
        )
    ).parsed
