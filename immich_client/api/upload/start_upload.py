from http import HTTPStatus
from typing import Any, cast

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.asset_media_response_dto import AssetMediaResponseDto
from ...models.start_upload_upload_complete import StartUploadUploadComplete
from ...types import UNSET, File, Response, Unset


def _get_kwargs(
    *,
    body: File | Unset = UNSET,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    repr_digest: str,
    upload_complete: StartUploadUploadComplete | Unset = UNSET,
    upload_draft_interop_version: int | Unset = UNSET,
    upload_length: int | Unset = UNSET,
    x_immich_asset_data: str,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}
    headers["repr-digest"] = repr_digest

    if not isinstance(upload_complete, Unset):
        headers["upload-complete"] = str(upload_complete)

    if not isinstance(upload_draft_interop_version, Unset):
        headers["upload-draft-interop-version"] = str(upload_draft_interop_version)

    if not isinstance(upload_length, Unset):
        headers["upload-length"] = str(upload_length)

    headers["x-immich-asset-data"] = x_immich_asset_data

    params: dict[str, Any] = {}

    params["key"] = key

    params["slug"] = slug

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/uploads",
        "params": params,
    }

    if not isinstance(body, Unset):
        _kwargs["content"] = body.payload
    headers["Content-Type"] = "application/octet-stream"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Any | AssetMediaResponseDto | None:
    if response.status_code == 104:
        response_104 = cast(Any, None)
        return response_104

    if response.status_code == 200:
        response_200 = AssetMediaResponseDto.from_dict(response.json())

        return response_200

    if response.status_code == 201:
        response_201 = cast(Any, None)
        return response_201

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[Any | AssetMediaResponseDto]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    body: File | Unset = UNSET,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    repr_digest: str,
    upload_complete: StartUploadUploadComplete | Unset = UNSET,
    upload_draft_interop_version: int | Unset = UNSET,
    upload_length: int | Unset = UNSET,
    x_immich_asset_data: str,
) -> Response[Any | AssetMediaResponseDto]:
    """Start an upload

     Starts a resumable upload of an asset. The request can carry the whole file or only its first part.

    Args:
        key (str | Unset):
        slug (str | Unset):
        repr_digest (str):
        upload_complete (StartUploadUploadComplete | Unset):
        upload_draft_interop_version (int | Unset):
        upload_length (int | Unset):
        x_immich_asset_data (str):  Example: original-file-name="photo.jpg", file-created-
            at="2024-01-01T00:00:00Z", file-modified-at="2024-01-01T00:00:00Z".
        body (File | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | AssetMediaResponseDto]
    """

    kwargs = _get_kwargs(
        body=body,
        key=key,
        slug=slug,
        repr_digest=repr_digest,
        upload_complete=upload_complete,
        upload_draft_interop_version=upload_draft_interop_version,
        upload_length=upload_length,
        x_immich_asset_data=x_immich_asset_data,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    body: File | Unset = UNSET,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    repr_digest: str,
    upload_complete: StartUploadUploadComplete | Unset = UNSET,
    upload_draft_interop_version: int | Unset = UNSET,
    upload_length: int | Unset = UNSET,
    x_immich_asset_data: str,
) -> Any | AssetMediaResponseDto | None:
    """Start an upload

     Starts a resumable upload of an asset. The request can carry the whole file or only its first part.

    Args:
        key (str | Unset):
        slug (str | Unset):
        repr_digest (str):
        upload_complete (StartUploadUploadComplete | Unset):
        upload_draft_interop_version (int | Unset):
        upload_length (int | Unset):
        x_immich_asset_data (str):  Example: original-file-name="photo.jpg", file-created-
            at="2024-01-01T00:00:00Z", file-modified-at="2024-01-01T00:00:00Z".
        body (File | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | AssetMediaResponseDto
    """

    return sync_detailed(
        client=client,
        body=body,
        key=key,
        slug=slug,
        repr_digest=repr_digest,
        upload_complete=upload_complete,
        upload_draft_interop_version=upload_draft_interop_version,
        upload_length=upload_length,
        x_immich_asset_data=x_immich_asset_data,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    body: File | Unset = UNSET,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    repr_digest: str,
    upload_complete: StartUploadUploadComplete | Unset = UNSET,
    upload_draft_interop_version: int | Unset = UNSET,
    upload_length: int | Unset = UNSET,
    x_immich_asset_data: str,
) -> Response[Any | AssetMediaResponseDto]:
    """Start an upload

     Starts a resumable upload of an asset. The request can carry the whole file or only its first part.

    Args:
        key (str | Unset):
        slug (str | Unset):
        repr_digest (str):
        upload_complete (StartUploadUploadComplete | Unset):
        upload_draft_interop_version (int | Unset):
        upload_length (int | Unset):
        x_immich_asset_data (str):  Example: original-file-name="photo.jpg", file-created-
            at="2024-01-01T00:00:00Z", file-modified-at="2024-01-01T00:00:00Z".
        body (File | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | AssetMediaResponseDto]
    """

    kwargs = _get_kwargs(
        body=body,
        key=key,
        slug=slug,
        repr_digest=repr_digest,
        upload_complete=upload_complete,
        upload_draft_interop_version=upload_draft_interop_version,
        upload_length=upload_length,
        x_immich_asset_data=x_immich_asset_data,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    body: File | Unset = UNSET,
    key: str | Unset = UNSET,
    slug: str | Unset = UNSET,
    repr_digest: str,
    upload_complete: StartUploadUploadComplete | Unset = UNSET,
    upload_draft_interop_version: int | Unset = UNSET,
    upload_length: int | Unset = UNSET,
    x_immich_asset_data: str,
) -> Any | AssetMediaResponseDto | None:
    """Start an upload

     Starts a resumable upload of an asset. The request can carry the whole file or only its first part.

    Args:
        key (str | Unset):
        slug (str | Unset):
        repr_digest (str):
        upload_complete (StartUploadUploadComplete | Unset):
        upload_draft_interop_version (int | Unset):
        upload_length (int | Unset):
        x_immich_asset_data (str):  Example: original-file-name="photo.jpg", file-created-
            at="2024-01-01T00:00:00Z", file-modified-at="2024-01-01T00:00:00Z".
        body (File | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | AssetMediaResponseDto
    """

    return (
        await asyncio_detailed(
            client=client,
            body=body,
            key=key,
            slug=slug,
            repr_digest=repr_digest,
            upload_complete=upload_complete,
            upload_draft_interop_version=upload_draft_interop_version,
            upload_length=upload_length,
            x_immich_asset_data=x_immich_asset_data,
        )
    ).parsed
