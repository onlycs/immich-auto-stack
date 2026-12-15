from enum import StrEnum


class ImageFormat(StrEnum):
    JPEG = "jpeg"
    JXL = "jxl"
    WEBP = "webp"

    def __str__(self) -> str:
        return str(self.value)
