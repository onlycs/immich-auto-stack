from enum import StrEnum


class ReactionLevel(StrEnum):
    ALBUM = "album"
    ASSET = "asset"

    def __str__(self) -> str:
        return str(self.value)
