from enum import StrEnum


class QueueName(StrEnum):
    BACKGROUNDTASK = "backgroundTask"
    BACKUPDATABASE = "backupDatabase"
    DUPLICATEDETECTION = "duplicateDetection"
    EDITOR = "editor"
    FACEDETECTION = "faceDetection"
    FACIALRECOGNITION = "facialRecognition"
    INTEGRITYCHECK = "integrityCheck"
    LIBRARY = "library"
    METADATAEXTRACTION = "metadataExtraction"
    MIGRATION = "migration"
    NOTIFICATIONS = "notifications"
    OCR = "ocr"
    SEARCH = "search"
    SIDECAR = "sidecar"
    SMARTSEARCH = "smartSearch"
    STORAGETEMPLATEMIGRATION = "storageTemplateMigration"
    THUMBNAILGENERATION = "thumbnailGeneration"
    VIDEOCONVERSION = "videoConversion"
    WORKFLOW = "workflow"

    def __str__(self) -> str:
        return str(self.value)
