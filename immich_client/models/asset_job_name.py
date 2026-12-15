from enum import StrEnum


class AssetJobName(StrEnum):
    REFRESH_FACES = "refresh-faces"
    REFRESH_METADATA = "refresh-metadata"
    REGENERATE_THUMBNAIL = "regenerate-thumbnail"
    TRANSCODE_VIDEO = "transcode-video"

    def __str__(self) -> str:
        return str(self.value)
