from enum import StrEnum


class ReactionType(StrEnum):
    COMMENT = "comment"
    LIKE = "like"

    def __str__(self) -> str:
        return str(self.value)
