from enum import IntEnum


class ServerFeatureLevel(IntEnum):
    FEATURE_LEVEL = 1
    PASSKEYS = 2

    def __str__(self) -> str:
        return str(self.value)
