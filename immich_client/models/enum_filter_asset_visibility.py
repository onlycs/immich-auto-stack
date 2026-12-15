from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.asset_visibility import AssetVisibility
from ..types import UNSET, Unset

T = TypeVar("T", bound="EnumFilterAssetVisibility")


@_attrs_define
class EnumFilterAssetVisibility:
    """
    Attributes:
        eq (AssetVisibility | Unset): Asset visibility
        in_ (list[AssetVisibility] | Unset):
        ne (AssetVisibility | Unset): Asset visibility
        not_in (list[AssetVisibility] | Unset):
    """

    eq: AssetVisibility | Unset = UNSET
    in_: list[AssetVisibility] | Unset = UNSET
    ne: AssetVisibility | Unset = UNSET
    not_in: list[AssetVisibility] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        eq: str | Unset = UNSET
        if not isinstance(self.eq, Unset):
            eq = self.eq.value

        in_: list[str] | Unset = UNSET
        if not isinstance(self.in_, Unset):
            in_ = []
            for in_item_data in self.in_:
                in_item = in_item_data.value
                in_.append(in_item)

        ne: str | Unset = UNSET
        if not isinstance(self.ne, Unset):
            ne = self.ne.value

        not_in: list[str] | Unset = UNSET
        if not isinstance(self.not_in, Unset):
            not_in = []
            for not_in_item_data in self.not_in:
                not_in_item = not_in_item_data.value
                not_in.append(not_in_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if eq is not UNSET:
            field_dict["eq"] = eq
        if in_ is not UNSET:
            field_dict["in"] = in_
        if ne is not UNSET:
            field_dict["ne"] = ne
        if not_in is not UNSET:
            field_dict["notIn"] = not_in

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        _eq = d.pop("eq", UNSET)
        eq: AssetVisibility | Unset
        if isinstance(_eq, Unset):
            eq = UNSET
        else:
            eq = AssetVisibility(_eq)

        _in_ = d.pop("in", UNSET)
        in_: list[AssetVisibility] | Unset = UNSET
        if _in_ is not UNSET:
            in_ = []
            for in_item_data in _in_:
                in_item = AssetVisibility(in_item_data)

                in_.append(in_item)

        _ne = d.pop("ne", UNSET)
        ne: AssetVisibility | Unset
        if isinstance(_ne, Unset):
            ne = UNSET
        else:
            ne = AssetVisibility(_ne)

        _not_in = d.pop("notIn", UNSET)
        not_in: list[AssetVisibility] | Unset = UNSET
        if _not_in is not UNSET:
            not_in = []
            for not_in_item_data in _not_in:
                not_in_item = AssetVisibility(not_in_item_data)

                not_in.append(not_in_item)

        enum_filter_asset_visibility = cls(
            eq=eq,
            in_=in_,
            ne=ne,
            not_in=not_in,
        )

        enum_filter_asset_visibility.additional_properties = d
        return enum_filter_asset_visibility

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
