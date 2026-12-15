from http import HTTPStatus
from typing import Any
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.asset_file_response_dto import AssetFileResponseDto
from ...models.asset_file_type import AssetFileType
from ...types import UNSET, Response, Unset


def _get_kwargs(
    *,
    asset_id: UUID,
    is_edited: bool | Unset = UNSET,
    is_progressive: bool | Unset = UNSET,
    is_transparent: bool | Unset = UNSET,
    type_: AssetFileType | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    json_asset_id = str(asset_id)
    params["assetId"] = json_asset_id

    params["isEdited"] = is_edited

    params["isProgressive"] = is_progressive

    params["isTransparent"] = is_transparent

    json_type_: str | Unset = UNSET
    if not isinstance(type_, Unset):
        json_type_ = type_.value

    params["type"] = json_type_

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/asset-files",
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> list[AssetFileResponseDto] | None:
    if response.status_code == 200:
        response_200 = []
        _response_200 = response.json()
        for response_200_item_data in _response_200:
            response_200_item = AssetFileResponseDto.from_dict(response_200_item_data)

            response_200.append(response_200_item)

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[list[AssetFileResponseDto]]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    asset_id: UUID,
    is_edited: bool | Unset = UNSET,
    is_progressive: bool | Unset = UNSET,
    is_transparent: bool | Unset = UNSET,
    type_: AssetFileType | Unset = UNSET,
) -> Response[list[AssetFileResponseDto]]:
    """Search asset files

     Returns all matching asset files.

    Args:
        asset_id (UUID):
        is_edited (bool | Unset):
        is_progressive (bool | Unset):
        is_transparent (bool | Unset):
        type_ (AssetFileType | Unset): Type of file

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[AssetFileResponseDto]]
    """

    kwargs = _get_kwargs(
        asset_id=asset_id,
        is_edited=is_edited,
        is_progressive=is_progressive,
        is_transparent=is_transparent,
        type_=type_,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    asset_id: UUID,
    is_edited: bool | Unset = UNSET,
    is_progressive: bool | Unset = UNSET,
    is_transparent: bool | Unset = UNSET,
    type_: AssetFileType | Unset = UNSET,
) -> list[AssetFileResponseDto] | None:
    """Search asset files

     Returns all matching asset files.

    Args:
        asset_id (UUID):
        is_edited (bool | Unset):
        is_progressive (bool | Unset):
        is_transparent (bool | Unset):
        type_ (AssetFileType | Unset): Type of file

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[AssetFileResponseDto]
    """

    return sync_detailed(
        client=client,
        asset_id=asset_id,
        is_edited=is_edited,
        is_progressive=is_progressive,
        is_transparent=is_transparent,
        type_=type_,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    asset_id: UUID,
    is_edited: bool | Unset = UNSET,
    is_progressive: bool | Unset = UNSET,
    is_transparent: bool | Unset = UNSET,
    type_: AssetFileType | Unset = UNSET,
) -> Response[list[AssetFileResponseDto]]:
    """Search asset files

     Returns all matching asset files.

    Args:
        asset_id (UUID):
        is_edited (bool | Unset):
        is_progressive (bool | Unset):
        is_transparent (bool | Unset):
        type_ (AssetFileType | Unset): Type of file

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[AssetFileResponseDto]]
    """

    kwargs = _get_kwargs(
        asset_id=asset_id,
        is_edited=is_edited,
        is_progressive=is_progressive,
        is_transparent=is_transparent,
        type_=type_,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    asset_id: UUID,
    is_edited: bool | Unset = UNSET,
    is_progressive: bool | Unset = UNSET,
    is_transparent: bool | Unset = UNSET,
    type_: AssetFileType | Unset = UNSET,
) -> list[AssetFileResponseDto] | None:
    """Search asset files

     Returns all matching asset files.

    Args:
        asset_id (UUID):
        is_edited (bool | Unset):
        is_progressive (bool | Unset):
        is_transparent (bool | Unset):
        type_ (AssetFileType | Unset): Type of file

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[AssetFileResponseDto]
    """

    return (
        await asyncio_detailed(
            client=client,
            asset_id=asset_id,
            is_edited=is_edited,
            is_progressive=is_progressive,
            is_transparent=is_transparent,
            type_=type_,
        )
    ).parsed
