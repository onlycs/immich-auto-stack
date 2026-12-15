from enum import StrEnum


class MemorySearchOrder(StrEnum):
    ASC = "asc"
    DESC = "desc"
    RANDOM = "random"

    def __str__(self) -> str:
        return str(self.value)
