from http import HTTPStatus
from io import BytesIO
from typing import Any
from urllib.parse import quote

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.integrity_report import IntegrityReport
from ...types import File, Response


def _get_kwargs(
    type_: IntegrityReport,
) -> dict[str, Any]:

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/admin/integrity/report/{type_}/csv".format(
            type_=quote(str(type_), safe=""),
        ),
    }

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
    type_: IntegrityReport,
    *,
    client: AuthenticatedClient,
) -> Response[File]:
    """Export integrity report by type as CSV

     Get all integrity report entries for a given type as a CSV

    Args:
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[File]
    """

    kwargs = _get_kwargs(
        type_=type_,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    type_: IntegrityReport,
    *,
    client: AuthenticatedClient,
) -> File | None:
    """Export integrity report by type as CSV

     Get all integrity report entries for a given type as a CSV

    Args:
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        File
    """

    return sync_detailed(
        type_=type_,
        client=client,
    ).parsed


async def asyncio_detailed(
    type_: IntegrityReport,
    *,
    client: AuthenticatedClient,
) -> Response[File]:
    """Export integrity report by type as CSV

     Get all integrity report entries for a given type as a CSV

    Args:
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[File]
    """

    kwargs = _get_kwargs(
        type_=type_,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    type_: IntegrityReport,
    *,
    client: AuthenticatedClient,
) -> File | None:
    """Export integrity report by type as CSV

     Get all integrity report entries for a given type as a CSV

    Args:
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        File
    """

    return (
        await asyncio_detailed(
            type_=type_,
            client=client,
        )
    ).parsed
