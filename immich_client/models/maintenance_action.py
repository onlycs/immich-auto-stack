from enum import StrEnum


class MaintenanceAction(StrEnum):
    END = "end"
    RESTORE_DATABASE = "restore_database"
    ROLLBACK = "rollback"
    SELECT_DATABASE_RESTORE = "select_database_restore"
    START = "start"

    def __str__(self) -> str:
        return str(self.value)
