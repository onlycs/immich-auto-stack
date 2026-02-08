from enum import Enum


class MaintenanceAction(str, Enum):
    END = "end"
    RESTORE_DATABASE = "restore_database"
    SELECT_DATABASE_RESTORE = "select_database_restore"
    START = "start"

    def __str__(self) -> str:
        return str(self.value)
