from enum import StrEnum


class PeopleUsersUpsertType(StrEnum):
    EVERYONE = "everyone"

    def __str__(self) -> str:
        return str(self.value)
