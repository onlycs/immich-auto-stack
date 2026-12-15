from enum import StrEnum


class LogLevel(StrEnum):
    DEBUG = "debug"
    ERROR = "error"
    FATAL = "fatal"
    LOG = "log"
    VERBOSE = "verbose"
    WARN = "warn"

    def __str__(self) -> str:
        return str(self.value)
