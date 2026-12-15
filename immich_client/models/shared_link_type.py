from enum import StrEnum


class SharedLinkType(StrEnum):
    ALBUM = "ALBUM"
    INDIVIDUAL = "INDIVIDUAL"

    def __str__(self) -> str:
        return str(self.value)
