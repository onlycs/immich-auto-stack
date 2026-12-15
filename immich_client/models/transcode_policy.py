from enum import StrEnum


class TranscodePolicy(StrEnum):
    ALL = "all"
    BITRATE = "bitrate"
    DISABLED = "disabled"
    OPTIMAL = "optimal"
    REQUIRED = "required"

    def __str__(self) -> str:
        return str(self.value)
