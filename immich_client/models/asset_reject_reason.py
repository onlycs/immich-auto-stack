from enum import StrEnum


class AssetRejectReason(StrEnum):
    DUPLICATE = "duplicate"
    UNSUPPORTED_FORMAT = "unsupported-format"

    def __str__(self) -> str:
        return str(self.value)
