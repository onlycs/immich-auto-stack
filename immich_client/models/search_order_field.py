from enum import StrEnum


class SearchOrderField(StrEnum):
    FILECREATEDAT = "fileCreatedAt"
    FILESIZEINBYTES = "fileSizeInBytes"
    LOCALDATETIME = "localDateTime"
    RATING = "rating"

    def __str__(self) -> str:
        return str(self.value)
