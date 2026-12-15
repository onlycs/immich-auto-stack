from enum import StrEnum


class ToneMapping(StrEnum):
    DISABLED = "disabled"
    HABLE = "hable"
    MOBIUS = "mobius"
    REINHARD = "reinhard"

    def __str__(self) -> str:
        return str(self.value)
