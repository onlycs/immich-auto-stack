from enum import StrEnum


class TranscodeHWAccel(StrEnum):
    DISABLED = "disabled"
    NVENC = "nvenc"
    QSV = "qsv"
    RKMPP = "rkmpp"
    VAAPI = "vaapi"

    def __str__(self) -> str:
        return str(self.value)
