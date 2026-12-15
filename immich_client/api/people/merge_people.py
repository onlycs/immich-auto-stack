from http import HTTPStatus
from typing import Any

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.bulk_id_response_dto import BulkIdResponseDto
from ...models.merge_person_dto import MergePersonDto
from ...types import Response


def _get_kwargs(
    *,
    body: MergePersonDto,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/people/merge",
    }

    _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> list[BulkIdResponseDto] | None:
    if response.status_code == 200:
        response_200 = []
        _response_200 = response.json()
        for response_200_item_data in _response_200:
            response_200_item = BulkIdResponseDto.from_dict(response_200_item_data)

            response_200.append(response_200_item)

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[list[BulkIdResponseDto]]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    body: MergePersonDto,
) -> Response[list[BulkIdResponseDto]]:
    """Merge people

     Merge an ordered list of people together into a single person. The final name and birth date are
    always the first defined value, following the order. Also automatically merges people for other
    users in the cluster group, skipping people that would result in overriding a previously set name or
    birth date.

    Args:
        body (MergePersonDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[BulkIdResponseDto]]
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
    body: MergePersonDto,
) -> list[BulkIdResponseDto] | None:
    """Merge people

     Merge an ordered list of people together into a single person. The final name and birth date are
    always the first defined value, following the order. Also automatically merges people for other
    users in the cluster group, skipping people that would result in overriding a previously set name or
    birth date.

    Args:
        body (MergePersonDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[BulkIdResponseDto]
    """

    return sync_detailed(
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    body: MergePersonDto,
) -> Response[list[BulkIdResponseDto]]:
    """Merge people

     Merge an ordered list of people together into a single person. The final name and birth date are
    always the first defined value, following the order. Also automatically merges people for other
    users in the cluster group, skipping people that would result in overriding a previously set name or
    birth date.

    Args:
        body (MergePersonDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[BulkIdResponseDto]]
    """

    kwargs = _get_kwargs(
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    body: MergePersonDto,
) -> list[BulkIdResponseDto] | None:
    """Merge people

     Merge an ordered list of people together into a single person. The final name and birth date are
    always the first defined value, following the order. Also automatically merges people for other
    users in the cluster group, skipping people that would result in overriding a previously set name or
    birth date.

    Args:
        body (MergePersonDto):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[BulkIdResponseDto]
    """

    return (
        await asyncio_detailed(
            client=client,
            body=body,
        )
    ).parsed
