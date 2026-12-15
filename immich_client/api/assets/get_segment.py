from http import HTTPStatus
from io import BytesIO
from typing import Any
from urllib.parse import quote
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...types import UNSET, File, Response, Unset


def _get_kwargs(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    filename: str,
    *,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_msn: int | Unset = UNSET,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}
    if not isinstance(x_immich_hls_msn, Unset):
        headers["x-immich-hls-msn"] = str(x_immich_hls_msn)

    params: dict[str, Any] = {}

    params["key"] = key

    params["slug"] = slug

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/assets/{id}/video/stream/{session_id}/{variant_index}/{filename}".format(
            id=quote(str(id), safe=""),
            session_id=quote(str(session_id), safe=""),
            variant_index=quote(str(variant_index), safe=""),
            filename=quote(str(filename), safe=""),
        ),
        "params": params,
    }

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(*, client: AuthenticatedClient | Client, response: httpx2.Response) -> File | None:
    if response.status_code == 200:
        response_200 = File(payload=BytesIO(response.content))

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(*, client: AuthenticatedClient | Client, response: httpx2.Response) -> Response[File]:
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
    filename: str,
    *,
    client: AuthenticatedClient,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_msn: int | Unset = UNSET,
) -> Response[File]:
    """Get HLS segment or init file

     Streams an HLS init segment (init.mp4) or media segment (seg_N.m4s).

    Args:
        id (UUID):
        session_id (UUID):
        variant_index (int):
        filename (str):
        key (str | Unset):
        slug (str | Unset):
        x_immich_hls_msn (int | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[File]
    """

    kwargs = _get_kwargs(
        id=id,
        session_id=session_id,
        variant_index=variant_index,
        filename=filename,
        key=key,
        slug=slug,
        x_immich_hls_msn=x_immich_hls_msn,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    filename: str,
    *,
    client: AuthenticatedClient,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_msn: int | Unset = UNSET,
) -> File | None:
    """Get HLS segment or init file

     Streams an HLS init segment (init.mp4) or media segment (seg_N.m4s).

    Args:
        id (UUID):
        session_id (UUID):
        variant_index (int):
        filename (str):
        key (str | Unset):
        slug (str | Unset):
        x_immich_hls_msn (int | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        File
    """

    return sync_detailed(
        id=id,
        session_id=session_id,
        variant_index=variant_index,
        filename=filename,
        client=client,
        key=key,
        slug=slug,
        x_immich_hls_msn=x_immich_hls_msn,
    ).parsed


async def asyncio_detailed(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    filename: str,
    *,
    client: AuthenticatedClient,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_msn: int | Unset = UNSET,
) -> Response[File]:
    """Get HLS segment or init file

     Streams an HLS init segment (init.mp4) or media segment (seg_N.m4s).

    Args:
        id (UUID):
        session_id (UUID):
        variant_index (int):
        filename (str):
        key (str | Unset):
        slug (str | Unset):
        x_immich_hls_msn (int | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[File]
    """

    kwargs = _get_kwargs(
        id=id,
        session_id=session_id,
        variant_index=variant_index,
        filename=filename,
        key=key,
        slug=slug,
        x_immich_hls_msn=x_immich_hls_msn,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    id: UUID,
    session_id: UUID,
    variant_index: int,
    filename: str,
    *,
    client: AuthenticatedClient,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    x_immich_hls_msn: int | Unset = UNSET,
) -> File | None:
    """Get HLS segment or init file

     Streams an HLS init segment (init.mp4) or media segment (seg_N.m4s).

    Args:
        id (UUID):
        session_id (UUID):
        variant_index (int):
        filename (str):
        key (str | Unset):
        slug (str | Unset):
        x_immich_hls_msn (int | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        File
    """

    return (
        await asyncio_detailed(
            id=id,
            session_id=session_id,
            variant_index=variant_index,
            filename=filename,
            client=client,
            key=key,
            slug=slug,
            x_immich_hls_msn=x_immich_hls_msn,
        )
    ).parsed
