from enum import StrEnum


class CalendarHeatmapType(StrEnum):
    TAKEN = "Taken"
    UPLOAD = "Upload"

    def __str__(self) -> str:
        return str(self.value)
