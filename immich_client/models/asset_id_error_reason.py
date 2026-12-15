from enum import StrEnum


class AssetIdErrorReason(StrEnum):
    DUPLICATE = "duplicate"
    NOT_FOUND = "not_found"
    NO_PERMISSION = "no_permission"

    def __str__(self) -> str:
        return str(self.value)
