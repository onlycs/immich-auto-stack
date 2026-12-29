from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.validation_format import ValidationFormat
from ..models.validation_issue_code import ValidationIssueCode
from ..types import UNSET, Unset

T = TypeVar("T", bound="ValidationIssueDto")


@_attrs_define
class ValidationIssueDto:
    """
    Attributes:
        code (ValidationIssueCode): Zod issue code
        message (str): English error message
        path (list[str]): Path to the failed field, array indices as strings
        exact (bool | Unset): Whether the value must equal the minimum/maximum (fixed length)
        format_ (ValidationFormat | Unset): Format that failed, for invalid_format
        inclusive (bool | Unset): Whether the minimum or maximum is allowed itself
        maximum (float | Unset): Maximum, for too_big
        minimum (float | Unset): Minimum, for too_small
    """

    code: ValidationIssueCode
    message: str
    path: list[str]
    exact: bool | Unset = UNSET
    format_: ValidationFormat | Unset = UNSET
    inclusive: bool | Unset = UNSET
    maximum: float | Unset = UNSET
    minimum: float | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        code = self.code.value

        message = self.message

        path = self.path

        exact = self.exact

        format_: str | Unset = UNSET
        if not isinstance(self.format_, Unset):
            format_ = self.format_.value

        inclusive = self.inclusive

        maximum = self.maximum

        minimum = self.minimum

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "code": code,
                "message": message,
                "path": path,
            }
        )
        if exact is not UNSET:
            field_dict["exact"] = exact
        if format_ is not UNSET:
            field_dict["format"] = format_
        if inclusive is not UNSET:
            field_dict["inclusive"] = inclusive
        if maximum is not UNSET:
            field_dict["maximum"] = maximum
        if minimum is not UNSET:
            field_dict["minimum"] = minimum

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        code = ValidationIssueCode(d.pop("code"))

        message = d.pop("message")

        path = cast(list[str], d.pop("path"))

        exact = d.pop("exact", UNSET)

        _format_ = d.pop("format", UNSET)
        format_: ValidationFormat | Unset
        if isinstance(_format_, Unset):
            format_ = UNSET
        else:
            format_ = ValidationFormat(_format_)

        inclusive = d.pop("inclusive", UNSET)

        maximum = d.pop("maximum", UNSET)

        minimum = d.pop("minimum", UNSET)

        validation_issue_dto = cls(
            code=code,
            message=message,
            path=path,
            exact=exact,
            format_=format_,
            inclusive=inclusive,
            maximum=maximum,
            minimum=minimum,
        )

        validation_issue_dto.additional_properties = d
        return validation_issue_dto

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
