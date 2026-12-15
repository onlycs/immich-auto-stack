from enum import StrEnum


class AssetOrderBy(StrEnum):
    CREATEDAT = "createdAt"
    TAKENAT = "takenAt"

    def __str__(self) -> str:
        return str(self.value)
