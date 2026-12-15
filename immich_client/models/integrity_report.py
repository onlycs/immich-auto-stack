from enum import StrEnum


class IntegrityReport(StrEnum):
    CHECKSUM_MISMATCH = "checksum_mismatch"
    MISSING_FILE = "missing_file"
    UNTRACKED_FILE = "untracked_file"

    def __str__(self) -> str:
        return str(self.value)
