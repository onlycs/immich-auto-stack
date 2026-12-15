from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar
from uuid import UUID

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="IdsFilter")


@_attrs_define
class IdsFilter:
    """
    Attributes:
        all_ (list[UUID] | Unset):
        any_ (list[UUID] | Unset):
        none (list[UUID] | Unset):
    """

    all_: list[UUID] | Unset = UNSET
    any_: list[UUID] | Unset = UNSET
    none: list[UUID] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        all_: list[str] | Unset = UNSET
        if not isinstance(self.all_, Unset):
            all_ = []
            for all_item_data in self.all_:
                all_item = str(all_item_data)
                all_.append(all_item)

        any_: list[str] | Unset = UNSET
        if not isinstance(self.any_, Unset):
            any_ = []
            for any_item_data in self.any_:
                any_item = str(any_item_data)
                any_.append(any_item)

        none: list[str] | Unset = UNSET
        if not isinstance(self.none, Unset):
            none = []
            for none_item_data in self.none:
                none_item = str(none_item_data)
                none.append(none_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if all_ is not UNSET:
            field_dict["all"] = all_
        if any_ is not UNSET:
            field_dict["any"] = any_
        if none is not UNSET:
            field_dict["none"] = none

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        _all_ = d.pop("all", UNSET)
        all_: list[UUID] | Unset = UNSET
        if _all_ is not UNSET:
            all_ = []
            for all_item_data in _all_:
                all_item = UUID(all_item_data)

                all_.append(all_item)

        _any_ = d.pop("any", UNSET)
        any_: list[UUID] | Unset = UNSET
        if _any_ is not UNSET:
            any_ = []
            for any_item_data in _any_:
                any_item = UUID(any_item_data)

                any_.append(any_item)

        _none = d.pop("none", UNSET)
        none: list[UUID] | Unset = UNSET
        if _none is not UNSET:
            none = []
            for none_item_data in _none:
                none_item = UUID(none_item_data)

                none.append(none_item)

        ids_filter = cls(
            all_=all_,
            any_=any_,
            none=none,
        )

        ids_filter.additional_properties = d
        return ids_filter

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
