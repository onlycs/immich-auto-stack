from enum import StrEnum


class ReleaseChannel(StrEnum):
    RELEASECANDIDATE = "releaseCandidate"
    STABLE = "stable"

    def __str__(self) -> str:
        return str(self.value)
