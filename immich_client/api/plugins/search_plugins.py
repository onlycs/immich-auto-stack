from http import HTTPStatus
from typing import Any
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.plugin_response_dto import PluginResponseDto
from ...types import UNSET, Response, Unset


def _get_kwargs(
    *,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    title: str | Unset = UNSET,
    version: str | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    params["description"] = description

    params["enabled"] = enabled

    json_id: str | Unset = UNSET
    if not isinstance(id, Unset):
        json_id = str(id)
    params["id"] = json_id

    params["name"] = name

    params["title"] = title

    params["version"] = version

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/plugins",
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> list[PluginResponseDto] | None:
    if response.status_code == 200:
        response_200 = []
        _response_200 = response.json()
        for response_200_item_data in _response_200:
            response_200_item = PluginResponseDto.from_dict(response_200_item_data)

            response_200.append(response_200_item)

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[list[PluginResponseDto]]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    title: str | Unset = UNSET,
    version: str | Unset = UNSET,
) -> Response[list[PluginResponseDto]]:
    """List all plugins

     Retrieve a list of plugins available to the authenticated user.

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        title (str | Unset):
        version (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[PluginResponseDto]]
    """

    kwargs = _get_kwargs(
        description=description,
        enabled=enabled,
        id=id,
        name=name,
        title=title,
        version=version,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    title: str | Unset = UNSET,
    version: str | Unset = UNSET,
) -> list[PluginResponseDto] | None:
    """List all plugins

     Retrieve a list of plugins available to the authenticated user.

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        title (str | Unset):
        version (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[PluginResponseDto]
    """

    return sync_detailed(
        client=client,
        description=description,
        enabled=enabled,
        id=id,
        name=name,
        title=title,
        version=version,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    title: str | Unset = UNSET,
    version: str | Unset = UNSET,
) -> Response[list[PluginResponseDto]]:
    """List all plugins

     Retrieve a list of plugins available to the authenticated user.

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        title (str | Unset):
        version (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[PluginResponseDto]]
    """

    kwargs = _get_kwargs(
        description=description,
        enabled=enabled,
        id=id,
        name=name,
        title=title,
        version=version,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    title: str | Unset = UNSET,
    version: str | Unset = UNSET,
) -> list[PluginResponseDto] | None:
    """List all plugins

     Retrieve a list of plugins available to the authenticated user.

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        title (str | Unset):
        version (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[PluginResponseDto]
    """

    return (
        await asyncio_detailed(
            client=client,
            description=description,
            enabled=enabled,
            id=id,
            name=name,
            title=title,
            version=version,
        )
    ).parsed
