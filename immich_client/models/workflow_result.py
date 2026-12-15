from enum import StrEnum


class WorkflowResult(StrEnum):
    COMPLETED = "completed"
    ERROR = "error"
    HALTED = "halted"

    def __str__(self) -> str:
        return str(self.value)
