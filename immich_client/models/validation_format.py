from enum import StrEnum


class ValidationFormat(StrEnum):
    DATE = "date"
    DATETIME = "datetime"
    EMAIL = "email"
    REGEX = "regex"
    URL = "url"
    UUID = "uuid"

    def __str__(self) -> str:
        return str(self.value)
