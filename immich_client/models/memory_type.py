from enum import StrEnum


class MemoryType(StrEnum):
    BIRTHDAY = "birthday"
    ON_THIS_DAY = "on_this_day"

    def __str__(self) -> str:
        return str(self.value)
