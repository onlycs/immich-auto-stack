from enum import StrEnum


class AssetFileType(StrEnum):
    ENCODED_VIDEO = "encoded_video"
    FULLSIZE = "fullsize"
    PREVIEW = "preview"
    SIDECAR = "sidecar"
    THUMBNAIL = "thumbnail"

    def __str__(self) -> str:
        return str(self.value)
