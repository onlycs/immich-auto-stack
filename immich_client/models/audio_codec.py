from enum import StrEnum


class AudioCodec(StrEnum):
    AAC = "aac"
    MP3 = "mp3"
    OPUS = "opus"
    PCM_S16LE = "pcm_s16le"

    def __str__(self) -> str:
        return str(self.value)
