from http import HTTPStatus
from typing import Any

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.storage_template_preview_dto import StorageTemplatePreviewDto
from ...models.storage_template_preview_response_dto import StorageTemplatePreviewResponseDto
from ...types import Response


def _get_kwargs(
    *,
    body: StorageTemplatePreviewDto,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/admin/config/storage-template/preview",
    }

    _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> StorageTemplatePreviewResponseDto | None:
    if response.status_code == 200:
        response_200 = StorageTemplatePreviewResponseDto.from_dict(response.json())

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[StorageTemplatePreviewResponseDto]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    body: StorageTemplatePreviewDto,
) -> Response[StorageTemplatePreviewResponseDto]:
    """Preview a storage template

     Render an example path from the provided storage template.

    Args:
        body (StorageTemplatePreviewDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[StorageTemplatePreviewResponseDto]
    """

    kwargs = _get_kwargs(
        body=body,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    body: StorageTemplatePreviewDto,
) -> StorageTemplatePreviewResponseDto | None:
    """Preview a storage template

     Render an example path from the provided storage template.

    Args:
        body (StorageTemplatePreviewDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        StorageTemplatePreviewResponseDto
    """

    return sync_detailed(
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    body: StorageTemplatePreviewDto,
) -> Response[StorageTemplatePreviewResponseDto]:
    """Preview a storage template

     Render an example path from the provided storage template.

    Args:
        body (StorageTemplatePreviewDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[StorageTemplatePreviewResponseDto]
    """

    kwargs = _get_kwargs(
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    body: StorageTemplatePreviewDto,
) -> StorageTemplatePreviewResponseDto | None:
    """Preview a storage template

     Render an example path from the provided storage template.

    Args:
        body (StorageTemplatePreviewDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        StorageTemplatePreviewResponseDto
    """

    return (
        await asyncio_detailed(
            client=client,
            body=body,
        )
    ).parsed
