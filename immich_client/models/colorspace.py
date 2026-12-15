from enum import StrEnum


class Colorspace(StrEnum):
    P3 = "p3"
    SRGB = "srgb"

    def __str__(self) -> str:
        return str(self.value)
