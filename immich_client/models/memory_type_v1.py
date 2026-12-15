from enum import StrEnum


class MemoryTypeV1(StrEnum):
    ON_THIS_DAY = "on_this_day"

    def __str__(self) -> str:
        return str(self.value)
