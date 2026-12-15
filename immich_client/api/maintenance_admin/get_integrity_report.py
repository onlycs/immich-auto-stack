from http import HTTPStatus
from typing import Any

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.integrity_report import IntegrityReport
from ...models.integrity_report_response_dto import IntegrityReportResponseDto
from ...types import UNSET, Response, Unset


def _get_kwargs(
    *,
    cursor: str | Unset = UNSET,
    limit: int | Unset = 500,
    type_: IntegrityReport,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    params["cursor"] = cursor

    params["limit"] = limit

    json_type_ = type_.value
    params["type"] = json_type_

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/admin/integrity/report",
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> IntegrityReportResponseDto | None:
    if response.status_code == 200:
        response_200 = IntegrityReportResponseDto.from_dict(response.json())

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[IntegrityReportResponseDto]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    cursor: str | Unset = UNSET,
    limit: int | Unset = 500,
    type_: IntegrityReport,
) -> Response[IntegrityReportResponseDto]:
    """Get integrity report by type

     Get all flagged items by integrity report type

    Args:
        cursor (str | Unset):
        limit (int | Unset):  Default: 500.
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[IntegrityReportResponseDto]
    """

    kwargs = _get_kwargs(
        cursor=cursor,
        limit=limit,
        type_=type_,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    cursor: str | Unset = UNSET,
    limit: int | Unset = 500,
    type_: IntegrityReport,
) -> IntegrityReportResponseDto | None:
    """Get integrity report by type

     Get all flagged items by integrity report type

    Args:
        cursor (str | Unset):
        limit (int | Unset):  Default: 500.
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        IntegrityReportResponseDto
    """

    return sync_detailed(
        client=client,
        cursor=cursor,
        limit=limit,
        type_=type_,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    cursor: str | Unset = UNSET,
    limit: int | Unset = 500,
    type_: IntegrityReport,
) -> Response[IntegrityReportResponseDto]:
    """Get integrity report by type

     Get all flagged items by integrity report type

    Args:
        cursor (str | Unset):
        limit (int | Unset):  Default: 500.
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[IntegrityReportResponseDto]
    """

    kwargs = _get_kwargs(
        cursor=cursor,
        limit=limit,
        type_=type_,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    cursor: str | Unset = UNSET,
    limit: int | Unset = 500,
    type_: IntegrityReport,
) -> IntegrityReportResponseDto | None:
    """Get integrity report by type

     Get all flagged items by integrity report type

    Args:
        cursor (str | Unset):
        limit (int | Unset):  Default: 500.
        type_ (IntegrityReport): Integrity report type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        IntegrityReportResponseDto
    """

    return (
        await asyncio_detailed(
            client=client,
            cursor=cursor,
            limit=limit,
            type_=type_,
        )
    ).parsed
