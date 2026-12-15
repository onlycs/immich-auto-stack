from enum import StrEnum


class NotificationType(StrEnum):
    ALBUMINVITE = "AlbumInvite"
    ALBUMUPDATE = "AlbumUpdate"
    BACKUPFAILED = "BackupFailed"
    CLUSTERGROUPREQUEST = "ClusterGroupRequest"
    CUSTOM = "Custom"
    JOBFAILED = "JobFailed"
    SYSTEMMESSAGE = "SystemMessage"

    def __str__(self) -> str:
        return str(self.value)
