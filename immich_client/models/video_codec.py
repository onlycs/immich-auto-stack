from enum import StrEnum


class VideoCodec(StrEnum):
    AV1 = "av1"
    H264 = "h264"
    HEVC = "hevc"
    VP9 = "vp9"

    def __str__(self) -> str:
        return str(self.value)
