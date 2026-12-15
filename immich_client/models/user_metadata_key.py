from enum import StrEnum


class UserMetadataKey(StrEnum):
    LICENSE = "license"
    ONBOARDING = "onboarding"
    PREFERENCES = "preferences"

    def __str__(self) -> str:
        return str(self.value)
