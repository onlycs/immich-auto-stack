from enum import StrEnum


class WorkflowTrigger(StrEnum):
    ASSETCREATE = "AssetCreate"
    ASSETMETADATAEXTRACTION = "AssetMetadataExtraction"
    ASSETOCREXTRACTION = "AssetOcrExtraction"
    ASSETTAGGED = "AssetTagged"

    def __str__(self) -> str:
        return str(self.value)
