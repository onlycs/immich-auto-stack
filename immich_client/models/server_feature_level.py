from enum import IntEnum


class ServerFeatureLevel(IntEnum):
    FEATURE_LEVEL = 1
    PASSKEYS = 2
    SYNC_PENDING_RESET = 3
    ALBUM_PINNING = 4
    RESUMABLE_UPLOADS = 5

    def __str__(self) -> str:
        return str(self.value)
