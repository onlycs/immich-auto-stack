from enum import Enum


class AssetMediaSize(str, Enum):
    FULLSIZE = "fullsize"
    ORIGINAL = "original"
    PREVIEW = "preview"
    THUMBNAIL = "thumbnail"

    def __str__(self) -> str:
        return str(self.value)
