from http import HTTPStatus
from typing import Any
from urllib.parse import quote
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...types import UNSET, Response, Unset


def _get_kwargs(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    *,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_pos: float | Unset = UNSET,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}
    if not isinstance(x_immich_hls_pos, Unset):
        headers["x-immich-hls-pos"] = str(x_immich_hls_pos)

    params: dict[str, Any] = {}

    params["key"] = key

    params["slug"] = slug

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/assets/{id}/video/stream/{session_id}/{variant_index}/playlist.m3u8".format(
            id=quote(str(id), safe=""),
            session_id=quote(str(session_id), safe=""),
            variant_index=quote(str(variant_index), safe=""),
        ),
        "params": params,
    }

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(*, client: AuthenticatedClient | Client, response: httpx2.Response) -> Any | None:
    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(*, client: AuthenticatedClient | Client, response: httpx2.Response) -> Response[Any]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    *,
    client: AuthenticatedClient,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_pos: float | Unset = UNSET,
) -> Response[Any]:
    """Get HLS media playlist

     Returns an HLS media playlist for one variant of the streaming session.

    Args:
        id (UUID):
        session_id (UUID):
        variant_index (int):
        key (str | Unset):
        slug (str | Unset):
        x_immich_hls_pos (float | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any]
    """

    kwargs = _get_kwargs(
        id=id,
        session_id=session_id,
        variant_index=variant_index,
        key=key,
        slug=slug,
        x_immich_hls_pos=x_immich_hls_pos,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


async def asyncio_detailed(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    *,
    client: AuthenticatedClient,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_pos: float | Unset = UNSET,
) -> Response[Any]:
    """Get HLS media playlist

     Returns an HLS media playlist for one variant of the streaming session.

    Args:
        id (UUID):
        session_id (UUID):
        variant_index (int):
        key (str | Unset):
        slug (str | Unset):
        x_immich_hls_pos (float | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any]
    """

    kwargs = _get_kwargs(
        id=id,
        session_id=session_id,
        variant_index=variant_index,
        key=key,
        slug=slug,
        x_immich_hls_pos=x_immich_hls_pos,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)
