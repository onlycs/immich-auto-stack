from enum import StrEnum


class SharingDirection(StrEnum):
    SHARED_BY = "shared-by"
    SHARED_WITH = "shared-with"

    def __str__(self) -> str:
        return str(self.value)
