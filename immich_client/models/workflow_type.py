from enum import StrEnum


class WorkflowType(StrEnum):
    ASSETV1 = "AssetV1"

    def __str__(self) -> str:
        return str(self.value)
