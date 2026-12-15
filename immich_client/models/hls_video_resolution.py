from enum import IntEnum


class HlsVideoResolution(IntEnum):
    VALUE_480 = 480
    VALUE_720 = 720
    VALUE_1080 = 1080
    VALUE_1440 = 1440
    VALUE_2160 = 2160

    def __str__(self) -> str:
        return str(self.value)
