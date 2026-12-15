from enum import StrEnum


class StorageFolder(StrEnum):
    BACKUPS = "backups"
    ENCODED_VIDEO = "encoded-video"
    LIBRARY = "library"
    PROFILE = "profile"
    THUMBS = "thumbs"
    UPLOAD = "upload"

    def __str__(self) -> str:
        return str(self.value)
