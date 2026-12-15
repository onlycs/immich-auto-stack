import datetime
from http import HTTPStatus
from typing import Any
from urllib.parse import quote
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.workflow_log_entry_dto import WorkflowLogEntryDto
from ...models.workflow_result import WorkflowResult
from ...types import UNSET, Response, Unset


def _get_kwargs(
    id: UUID,
    *,
    before: datetime.datetime | Unset = UNSET,
    limit: int | Unset = 50,
    result: WorkflowResult | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    json_before: str | Unset = UNSET
    if not isinstance(before, Unset):
        json_before = before.isoformat()
    params["before"] = json_before

    params["limit"] = limit

    json_result: str | Unset = UNSET
    if not isinstance(result, Unset):
        json_result = result.value

    params["result"] = json_result

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/workflows/{id}/logs".format(
            id=quote(str(id), safe=""),
        ),
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> list[WorkflowLogEntryDto] | None:
    if response.status_code == 200:
        response_200 = []
        _response_200 = response.json()
        for response_200_item_data in _response_200:
            response_200_item = WorkflowLogEntryDto.from_dict(response_200_item_data)

            response_200.append(response_200_item)

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[list[WorkflowLogEntryDto]]:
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
    before: datetime.datetime | Unset = UNSET,
    limit: int | Unset = 50,
    result: WorkflowResult | Unset = UNSET,
) -> Response[list[WorkflowLogEntryDto]]:
    """Retrieve workflow logs

     Retrieve logs of a workflows runs by ID

    Args:
        id (UUID):
        before (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        limit (int | Unset):  Default: 50.
        result (WorkflowResult | Unset): Workflow run result

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[WorkflowLogEntryDto]]
    """

    kwargs = _get_kwargs(
        id=id,
        before=before,
        limit=limit,
        result=result,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    id: UUID,
    *,
    client: AuthenticatedClient,
    before: datetime.datetime | Unset = UNSET,
    limit: int | Unset = 50,
    result: WorkflowResult | Unset = UNSET,
) -> list[WorkflowLogEntryDto] | None:
    """Retrieve workflow logs

     Retrieve logs of a workflows runs by ID

    Args:
        id (UUID):
        before (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        limit (int | Unset):  Default: 50.
        result (WorkflowResult | Unset): Workflow run result

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[WorkflowLogEntryDto]
    """

    return sync_detailed(
        id=id,
        client=client,
        before=before,
        limit=limit,
        result=result,
    ).parsed


async def asyncio_detailed(
    id: UUID,
    *,
    client: AuthenticatedClient,
    before: datetime.datetime | Unset = UNSET,
    limit: int | Unset = 50,
    result: WorkflowResult | Unset = UNSET,
) -> Response[list[WorkflowLogEntryDto]]:
    """Retrieve workflow logs

     Retrieve logs of a workflows runs by ID

    Args:
        id (UUID):
        before (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        limit (int | Unset):  Default: 50.
        result (WorkflowResult | Unset): Workflow run result

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[WorkflowLogEntryDto]]
    """

    kwargs = _get_kwargs(
        id=id,
        before=before,
        limit=limit,
        result=result,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    id: UUID,
    *,
    client: AuthenticatedClient,
    before: datetime.datetime | Unset = UNSET,
    limit: int | Unset = 50,
    result: WorkflowResult | Unset = UNSET,
) -> list[WorkflowLogEntryDto] | None:
    """Retrieve workflow logs

     Retrieve logs of a workflows runs by ID

    Args:
        id (UUID):
        before (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        limit (int | Unset):  Default: 50.
        result (WorkflowResult | Unset): Workflow run result

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[WorkflowLogEntryDto]
    """

    return (
        await asyncio_detailed(
            id=id,
            client=client,
            before=before,
            limit=limit,
            result=result,
        )
    ).parsed
