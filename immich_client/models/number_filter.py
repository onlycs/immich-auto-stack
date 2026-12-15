from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="NumberFilter")


@_attrs_define
class NumberFilter:
    """
    Attributes:
        eq (float | Unset):
        gt (float | Unset):
        gte (float | Unset):
        in_ (list[float] | Unset):
        lt (float | Unset):
        lte (float | Unset):
        ne (float | Unset):
        not_in (list[float] | Unset):
    """

    eq: float | Unset = UNSET
    gt: float | Unset = UNSET
    gte: float | Unset = UNSET
    in_: list[float] | Unset = UNSET
    lt: float | Unset = UNSET
    lte: float | Unset = UNSET
    ne: float | Unset = UNSET
    not_in: list[float] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        eq = self.eq

        gt = self.gt

        gte = self.gte

        in_: list[float] | Unset = UNSET
        if not isinstance(self.in_, Unset):
            in_ = self.in_

        lt = self.lt

        lte = self.lte

        ne = self.ne

        not_in: list[float] | Unset = UNSET
        if not isinstance(self.not_in, Unset):
            not_in = self.not_in

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if eq is not UNSET:
            field_dict["eq"] = eq
        if gt is not UNSET:
            field_dict["gt"] = gt
        if gte is not UNSET:
            field_dict["gte"] = gte
        if in_ is not UNSET:
            field_dict["in"] = in_
        if lt is not UNSET:
            field_dict["lt"] = lt
        if lte is not UNSET:
            field_dict["lte"] = lte
        if ne is not UNSET:
            field_dict["ne"] = ne
        if not_in is not UNSET:
            field_dict["notIn"] = not_in

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        eq = d.pop("eq", UNSET)

        gt = d.pop("gt", UNSET)

        gte = d.pop("gte", UNSET)

        in_ = cast(list[float], d.pop("in", UNSET))

        lt = d.pop("lt", UNSET)

        lte = d.pop("lte", UNSET)

        ne = d.pop("ne", UNSET)

        not_in = cast(list[float], d.pop("notIn", UNSET))

        number_filter = cls(
            eq=eq,
            gt=gt,
            gte=gte,
            in_=in_,
            lt=lt,
            lte=lte,
            ne=ne,
            not_in=not_in,
        )

        number_filter.additional_properties = d
        return number_filter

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
