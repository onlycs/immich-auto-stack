from enum import StrEnum


class PersonUpdateStrategy(StrEnum):
    EVERYONE = "everyone"
    SELF = "self"

    def __str__(self) -> str:
        return str(self.value)
