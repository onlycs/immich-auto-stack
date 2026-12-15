from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="StringPatternFilter")


@_attrs_define
class StringPatternFilter:
    """
    Attributes:
        ends_with (str | Unset):
        eq (None | str | Unset):
        in_ (list[str] | Unset):
        like (str | Unset):
        ne (None | str | Unset):
        not_in (list[str] | Unset):
        not_like (str | Unset):
        starts_with (str | Unset):
    """

    ends_with: str | Unset = UNSET
    eq: None | str | Unset = UNSET
    in_: list[str] | Unset = UNSET
    like: str | Unset = UNSET
    ne: None | str | Unset = UNSET
    not_in: list[str] | Unset = UNSET
    not_like: str | Unset = UNSET
    starts_with: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        ends_with = self.ends_with

        eq: None | str | Unset
        if isinstance(self.eq, Unset):
            eq = UNSET
        else:
            eq = self.eq

        in_: list[str] | Unset = UNSET
        if not isinstance(self.in_, Unset):
            in_ = self.in_

        like = self.like

        ne: None | str | Unset
        if isinstance(self.ne, Unset):
            ne = UNSET
        else:
            ne = self.ne

        not_in: list[str] | Unset = UNSET
        if not isinstance(self.not_in, Unset):
            not_in = self.not_in

        not_like = self.not_like

        starts_with = self.starts_with

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if ends_with is not UNSET:
            field_dict["endsWith"] = ends_with
        if eq is not UNSET:
            field_dict["eq"] = eq
        if in_ is not UNSET:
            field_dict["in"] = in_
        if like is not UNSET:
            field_dict["like"] = like
        if ne is not UNSET:
            field_dict["ne"] = ne
        if not_in is not UNSET:
            field_dict["notIn"] = not_in
        if not_like is not UNSET:
            field_dict["notLike"] = not_like
        if starts_with is not UNSET:
            field_dict["startsWith"] = starts_with

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        ends_with = d.pop("endsWith", UNSET)

        def _parse_eq(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        eq = _parse_eq(d.pop("eq", UNSET))

        in_ = cast(list[str], d.pop("in", UNSET))

        like = d.pop("like", UNSET)

        def _parse_ne(data: object) -> None | str | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(None | str | Unset, data)

        ne = _parse_ne(d.pop("ne", UNSET))

        not_in = cast(list[str], d.pop("notIn", UNSET))

        not_like = d.pop("notLike", UNSET)

        starts_with = d.pop("startsWith", UNSET)

        string_pattern_filter = cls(
            ends_with=ends_with,
            eq=eq,
            in_=in_,
            like=like,
            ne=ne,
            not_in=not_in,
            not_like=not_like,
            starts_with=starts_with,
        )

        string_pattern_filter.additional_properties = d
        return string_pattern_filter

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
