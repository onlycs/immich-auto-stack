from enum import StrEnum


class AssetEditAction(StrEnum):
    CROP = "crop"
    MIRROR = "mirror"
    ROTATE = "rotate"

    def __str__(self) -> str:
        return str(self.value)
