from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.calendar_heatmap_response_dto_series_item import CalendarHeatmapResponseDtoSeriesItem


T = TypeVar("T", bound="CalendarHeatmapResponseDto")


@_attrs_define
class CalendarHeatmapResponseDto:
    """
    Attributes:
        from_ (str): Start date in UTC Example: 2024-01-01.
        series (list[CalendarHeatmapResponseDtoSeriesItem]):
        to (str): End date in UTC Example: 2024-12-31.
        total_count (int): Total activity count over the period
    """

    from_: str
    series: list[CalendarHeatmapResponseDtoSeriesItem]
    to: str
    total_count: int
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from_ = self.from_

        series = []
        for series_item_data in self.series:
            series_item = series_item_data.to_dict()
            series.append(series_item)

        to = self.to

        total_count = self.total_count

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "from": from_,
                "series": series,
                "to": to,
                "totalCount": total_count,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.calendar_heatmap_response_dto_series_item import CalendarHeatmapResponseDtoSeriesItem  # noqa: PLC0415

        d = dict(src_dict)
        from_ = d.pop("from")

        series = []
        _series = d.pop("series")
        for series_item_data in _series:
            series_item = CalendarHeatmapResponseDtoSeriesItem.from_dict(series_item_data)

            series.append(series_item)

        to = d.pop("to")

        total_count = d.pop("totalCount")

        calendar_heatmap_response_dto = cls(
            from_=from_,
            series=series,
            to=to,
            total_count=total_count,
        )

        calendar_heatmap_response_dto.additional_properties = d
        return calendar_heatmap_response_dto

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
