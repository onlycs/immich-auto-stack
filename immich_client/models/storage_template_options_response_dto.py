from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.storage_template_preset_dto import StorageTemplatePresetDto


T = TypeVar("T", bound="StorageTemplateOptionsResponseDto")


@_attrs_define
class StorageTemplateOptionsResponseDto:
    """
    Attributes:
        day_options (list[str]): Available day format options for storage template
        hour_options (list[str]): Available hour format options for storage template
        minute_options (list[str]): Available minute format options for storage template
        month_options (list[str]): Available month format options for storage template
        presets (list[StorageTemplatePresetDto]): Preset storage templates with an example path
        second_options (list[str]): Available second format options for storage template
        week_options (list[str]): Available week format options for storage template
        year_options (list[str]): Available year format options for storage template
    """

    day_options: list[str]
    hour_options: list[str]
    minute_options: list[str]
    month_options: list[str]
    presets: list[StorageTemplatePresetDto]
    second_options: list[str]
    week_options: list[str]
    year_options: list[str]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        day_options = self.day_options

        hour_options = self.hour_options

        minute_options = self.minute_options

        month_options = self.month_options

        presets = []
        for presets_item_data in self.presets:
            presets_item = presets_item_data.to_dict()
            presets.append(presets_item)

        second_options = self.second_options

        week_options = self.week_options

        year_options = self.year_options

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "dayOptions": day_options,
                "hourOptions": hour_options,
                "minuteOptions": minute_options,
                "monthOptions": month_options,
                "presets": presets,
                "secondOptions": second_options,
                "weekOptions": week_options,
                "yearOptions": year_options,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.storage_template_preset_dto import StorageTemplatePresetDto  # noqa: PLC0415

        d = dict(src_dict)
        day_options = cast(list[str], d.pop("dayOptions"))

        hour_options = cast(list[str], d.pop("hourOptions"))

        minute_options = cast(list[str], d.pop("minuteOptions"))

        month_options = cast(list[str], d.pop("monthOptions"))

        presets = []
        _presets = d.pop("presets")
        for presets_item_data in _presets:
            presets_item = StorageTemplatePresetDto.from_dict(presets_item_data)

            presets.append(presets_item)

        second_options = cast(list[str], d.pop("secondOptions"))

        week_options = cast(list[str], d.pop("weekOptions"))

        year_options = cast(list[str], d.pop("yearOptions"))

        storage_template_options_response_dto = cls(
            day_options=day_options,
            hour_options=hour_options,
            minute_options=minute_options,
            month_options=month_options,
            presets=presets,
            second_options=second_options,
            week_options=week_options,
            year_options=year_options,
        )

        storage_template_options_response_dto.additional_properties = d
        return storage_template_options_response_dto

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
