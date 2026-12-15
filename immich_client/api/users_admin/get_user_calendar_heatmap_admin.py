import datetime
from http import HTTPStatus
from typing import Any
from urllib.parse import quote
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.calendar_heatmap_response_dto import CalendarHeatmapResponseDto
from ...models.calendar_heatmap_type import CalendarHeatmapType
from ...types import UNSET, Response, Unset


def _get_kwargs(
    id: UUID,
    *,
    from_: datetime.date | Unset = UNSET,
    to: datetime.date | Unset = UNSET,
    type_: CalendarHeatmapType | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    json_from_: str | Unset = UNSET
    if not isinstance(from_, Unset):
        json_from_ = from_.isoformat()
    params["from"] = json_from_

    json_to: str | Unset = UNSET
    if not isinstance(to, Unset):
        json_to = to.isoformat()
    params["to"] = json_to

    json_type_: str | Unset = UNSET
    if not isinstance(type_, Unset):
        json_type_ = type_.value

    params["type"] = json_type_

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/admin/users/{id}/calendar-heatmap".format(
            id=quote(str(id), safe=""),
        ),
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> CalendarHeatmapResponseDto | None:
    if response.status_code == 200:
        response_200 = CalendarHeatmapResponseDto.from_dict(response.json())

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[CalendarHeatmapResponseDto]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    id: UUID,
    *,
    client: AuthenticatedClient,
    from_: datetime.date | Unset = UNSET,
    to: datetime.date | Unset = UNSET,
    type_: CalendarHeatmapType | Unset = UNSET,
) -> Response[CalendarHeatmapResponseDto]:
    """Retrieve calendar heatmap activity

     Retrieve activity counts for a specified period, in a calendar heatmap format.

    Args:
        id (UUID):
        from_ (datetime.date | Unset):  Example: 2024-01-01.
        to (datetime.date | Unset):  Example: 2024-01-01.
        type_ (CalendarHeatmapType | Unset): Type of calendar heatmap

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[CalendarHeatmapResponseDto]
    """

    kwargs = _get_kwargs(
        id=id,
        from_=from_,
        to=to,
        type_=type_,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    id: UUID,
    *,
    client: AuthenticatedClient,
    from_: datetime.date | Unset = UNSET,
    to: datetime.date | Unset = UNSET,
    type_: CalendarHeatmapType | Unset = UNSET,
) -> CalendarHeatmapResponseDto | None:
    """Retrieve calendar heatmap activity

     Retrieve activity counts for a specified period, in a calendar heatmap format.

    Args:
        id (UUID):
        from_ (datetime.date | Unset):  Example: 2024-01-01.
        to (datetime.date | Unset):  Example: 2024-01-01.
        type_ (CalendarHeatmapType | Unset): Type of calendar heatmap

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        CalendarHeatmapResponseDto
    """

    return sync_detailed(
        id=id,
        client=client,
        from_=from_,
        to=to,
        type_=type_,
    ).parsed


async def asyncio_detailed(
    id: UUID,
    *,
    client: AuthenticatedClient,
    from_: datetime.date | Unset = UNSET,
    to: datetime.date | Unset = UNSET,
    type_: CalendarHeatmapType | Unset = UNSET,
) -> Response[CalendarHeatmapResponseDto]:
    """Retrieve calendar heatmap activity

     Retrieve activity counts for a specified period, in a calendar heatmap format.

    Args:
        id (UUID):
        from_ (datetime.date | Unset):  Example: 2024-01-01.
        to (datetime.date | Unset):  Example: 2024-01-01.
        type_ (CalendarHeatmapType | Unset): Type of calendar heatmap

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[CalendarHeatmapResponseDto]
    """

    kwargs = _get_kwargs(
        id=id,
        from_=from_,
        to=to,
        type_=type_,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    id: UUID,
    *,
    client: AuthenticatedClient,
    from_: datetime.date | Unset = UNSET,
    to: datetime.date | Unset = UNSET,
    type_: CalendarHeatmapType | Unset = UNSET,
) -> CalendarHeatmapResponseDto | None:
    """Retrieve calendar heatmap activity

     Retrieve activity counts for a specified period, in a calendar heatmap format.

    Args:
        id (UUID):
        from_ (datetime.date | Unset):  Example: 2024-01-01.
        to (datetime.date | Unset):  Example: 2024-01-01.
        type_ (CalendarHeatmapType | Unset): Type of calendar heatmap

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        CalendarHeatmapResponseDto
    """

    return (
        await asyncio_detailed(
            id=id,
            client=client,
            from_=from_,
            to=to,
            type_=type_,
        )
    ).parsed
