from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="DateFilter")


@_attrs_define
class DateFilter:
    """
    Attributes:
        eq (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        gt (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        gte (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        lt (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        lte (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
        ne (datetime.datetime | Unset):  Example: 2024-01-01T00:00:00.000Z.
    """

    eq: datetime.datetime | Unset = UNSET
    gt: datetime.datetime | Unset = UNSET
    gte: datetime.datetime | Unset = UNSET
    lt: datetime.datetime | Unset = UNSET
    lte: datetime.datetime | Unset = UNSET
    ne: datetime.datetime | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        eq: str | Unset = UNSET
        if not isinstance(self.eq, Unset):
            eq = self.eq.isoformat()

        gt: str | Unset = UNSET
        if not isinstance(self.gt, Unset):
            gt = self.gt.isoformat()

        gte: str | Unset = UNSET
        if not isinstance(self.gte, Unset):
            gte = self.gte.isoformat()

        lt: str | Unset = UNSET
        if not isinstance(self.lt, Unset):
            lt = self.lt.isoformat()

        lte: str | Unset = UNSET
        if not isinstance(self.lte, Unset):
            lte = self.lte.isoformat()

        ne: str | Unset = UNSET
        if not isinstance(self.ne, Unset):
            ne = self.ne.isoformat()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if eq is not UNSET:
            field_dict["eq"] = eq
        if gt is not UNSET:
            field_dict["gt"] = gt
        if gte is not UNSET:
            field_dict["gte"] = gte
        if lt is not UNSET:
            field_dict["lt"] = lt
        if lte is not UNSET:
            field_dict["lte"] = lte
        if ne is not UNSET:
            field_dict["ne"] = ne

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        _eq = d.pop("eq", UNSET)
        eq: datetime.datetime | Unset
        if isinstance(_eq, Unset):
            eq = UNSET
        else:
            eq = datetime.datetime.fromisoformat(_eq)

        _gt = d.pop("gt", UNSET)
        gt: datetime.datetime | Unset
        if isinstance(_gt, Unset):
            gt = UNSET
        else:
            gt = datetime.datetime.fromisoformat(_gt)

        _gte = d.pop("gte", UNSET)
        gte: datetime.datetime | Unset
        if isinstance(_gte, Unset):
            gte = UNSET
        else:
            gte = datetime.datetime.fromisoformat(_gte)

        _lt = d.pop("lt", UNSET)
        lt: datetime.datetime | Unset
        if isinstance(_lt, Unset):
            lt = UNSET
        else:
            lt = datetime.datetime.fromisoformat(_lt)

        _lte = d.pop("lte", UNSET)
        lte: datetime.datetime | Unset
        if isinstance(_lte, Unset):
            lte = UNSET
        else:
            lte = datetime.datetime.fromisoformat(_lte)

        _ne = d.pop("ne", UNSET)
        ne: datetime.datetime | Unset
        if isinstance(_ne, Unset):
            ne = UNSET
        else:
            ne = datetime.datetime.fromisoformat(_ne)

        date_filter = cls(
            eq=eq,
            gt=gt,
            gte=gte,
            lt=lt,
            lte=lte,
            ne=ne,
        )

        date_filter.additional_properties = d
        return date_filter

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
