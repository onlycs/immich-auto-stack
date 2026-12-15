from http import HTTPStatus
from typing import Any
from uuid import UUID

import httpx2

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.plugin_method_response_dto import PluginMethodResponseDto
from ...models.workflow_trigger import WorkflowTrigger
from ...models.workflow_type import WorkflowType
from ...types import UNSET, Response, Unset


def _get_kwargs(
    *,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    plugin_name: str | Unset = UNSET,
    plugin_version: str | Unset = UNSET,
    title: str | Unset = UNSET,
    trigger: WorkflowTrigger | Unset = UNSET,
    type_: WorkflowType | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    params["description"] = description

    params["enabled"] = enabled

    json_id: str | Unset = UNSET
    if not isinstance(id, Unset):
        json_id = str(id)
    params["id"] = json_id

    params["name"] = name

    params["pluginName"] = plugin_name

    params["pluginVersion"] = plugin_version

    params["title"] = title

    json_trigger: str | Unset = UNSET
    if not isinstance(trigger, Unset):
        json_trigger = trigger.value

    params["trigger"] = json_trigger

    json_type_: str | Unset = UNSET
    if not isinstance(type_, Unset):
        json_type_ = type_.value

    params["type"] = json_type_

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/plugins/methods",
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> list[PluginMethodResponseDto] | None:
    if response.status_code == 200:
        response_200 = []
        _response_200 = response.json()
        for response_200_item_data in _response_200:
            response_200_item = PluginMethodResponseDto.from_dict(response_200_item_data)

            response_200.append(response_200_item)

        return response_200

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx2.Response
) -> Response[list[PluginMethodResponseDto]]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    plugin_name: str | Unset = UNSET,
    plugin_version: str | Unset = UNSET,
    title: str | Unset = UNSET,
    trigger: WorkflowTrigger | Unset = UNSET,
    type_: WorkflowType | Unset = UNSET,
) -> Response[list[PluginMethodResponseDto]]:
    """Retrieve plugin methods

     Retrieve a list of plugin methods

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        plugin_name (str | Unset):
        plugin_version (str | Unset):
        title (str | Unset):
        trigger (WorkflowTrigger | Unset): Plugin trigger type
        type_ (WorkflowType | Unset): Workflow type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[PluginMethodResponseDto]]
    """

    kwargs = _get_kwargs(
        description=description,
        enabled=enabled,
        id=id,
        name=name,
        plugin_name=plugin_name,
        plugin_version=plugin_version,
        title=title,
        trigger=trigger,
        type_=type_,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    plugin_name: str | Unset = UNSET,
    plugin_version: str | Unset = UNSET,
    title: str | Unset = UNSET,
    trigger: WorkflowTrigger | Unset = UNSET,
    type_: WorkflowType | Unset = UNSET,
) -> list[PluginMethodResponseDto] | None:
    """Retrieve plugin methods

     Retrieve a list of plugin methods

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        plugin_name (str | Unset):
        plugin_version (str | Unset):
        title (str | Unset):
        trigger (WorkflowTrigger | Unset): Plugin trigger type
        type_ (WorkflowType | Unset): Workflow type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[PluginMethodResponseDto]
    """

    return sync_detailed(
        client=client,
        description=description,
        enabled=enabled,
        id=id,
        name=name,
        plugin_name=plugin_name,
        plugin_version=plugin_version,
        title=title,
        trigger=trigger,
        type_=type_,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    plugin_name: str | Unset = UNSET,
    plugin_version: str | Unset = UNSET,
    title: str | Unset = UNSET,
    trigger: WorkflowTrigger | Unset = UNSET,
    type_: WorkflowType | Unset = UNSET,
) -> Response[list[PluginMethodResponseDto]]:
    """Retrieve plugin methods

     Retrieve a list of plugin methods

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        plugin_name (str | Unset):
        plugin_version (str | Unset):
        title (str | Unset):
        trigger (WorkflowTrigger | Unset): Plugin trigger type
        type_ (WorkflowType | Unset): Workflow type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[list[PluginMethodResponseDto]]
    """

    kwargs = _get_kwargs(
        description=description,
        enabled=enabled,
        id=id,
        name=name,
        plugin_name=plugin_name,
        plugin_version=plugin_version,
        title=title,
        trigger=trigger,
        type_=type_,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    description: str | Unset = UNSET,
    enabled: bool | Unset = UNSET,
    id: UUID | Unset = UNSET,
    name: str | Unset = UNSET,
    plugin_name: str | Unset = UNSET,
    plugin_version: str | Unset = UNSET,
    title: str | Unset = UNSET,
    trigger: WorkflowTrigger | Unset = UNSET,
    type_: WorkflowType | Unset = UNSET,
) -> list[PluginMethodResponseDto] | None:
    """Retrieve plugin methods

     Retrieve a list of plugin methods

    Args:
        description (str | Unset):
        enabled (bool | Unset):
        id (UUID | Unset):
        name (str | Unset):
        plugin_name (str | Unset):
        plugin_version (str | Unset):
        title (str | Unset):
        trigger (WorkflowTrigger | Unset): Plugin trigger type
        type_ (WorkflowType | Unset): Workflow type

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx2.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        list[PluginMethodResponseDto]
    """

    return (
        await asyncio_detailed(
            client=client,
            description=description,
            enabled=enabled,
            id=id,
            name=name,
            plugin_name=plugin_name,
            plugin_version=plugin_version,
            title=title,
            trigger=trigger,
            type_=type_,
        )
    ).parsed
