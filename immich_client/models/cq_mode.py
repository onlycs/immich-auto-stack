from enum import StrEnum


class CQMode(StrEnum):
    AUTO = "auto"
    CQP = "cqp"
    ICQ = "icq"

    def __str__(self) -> str:
        return str(self.value)
