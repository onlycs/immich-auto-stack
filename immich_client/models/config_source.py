from enum import StrEnum


class ConfigSource(StrEnum):
    DATABASE = "database"
    DEFAULT = "default"
    ENV = "env"
    FILE = "file"

    def __str__(self) -> str:
        return str(self.value)
