from enum import StrEnum


class SourceType(StrEnum):
    EXIF = "exif"
    MACHINE_LEARNING = "machine-learning"
    MANUAL = "manual"

    def __str__(self) -> str:
        return str(self.value)
