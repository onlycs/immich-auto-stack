from enum import StrEnum


class EmailTemplate(StrEnum):
    ALBUM_INVITE = "album-invite"
    ALBUM_UPDATE = "album-update"
    RESET_PASSWORD = "reset-password"
    TEST = "test"
    WELCOME = "welcome"

    def __str__(self) -> str:
        return str(self.value)
