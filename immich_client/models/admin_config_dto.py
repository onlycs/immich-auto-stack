from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.admin_config_backups_dto import AdminConfigBackupsDto
    from ..models.admin_config_f_fmpeg_dto import AdminConfigFFmpegDto
    from ..models.admin_config_image_dto import AdminConfigImageDto
    from ..models.admin_config_integrity_checks_dto import AdminConfigIntegrityChecksDto
    from ..models.admin_config_job_dto import AdminConfigJobDto
    from ..models.admin_config_library_dto import AdminConfigLibraryDto
    from ..models.admin_config_logging_dto import AdminConfigLoggingDto
    from ..models.admin_config_machine_learning_dto import AdminConfigMachineLearningDto
    from ..models.admin_config_map_dto import AdminConfigMapDto
    from ..models.admin_config_metadata_dto import AdminConfigMetadataDto
    from ..models.admin_config_new_version_check_dto import AdminConfigNewVersionCheckDto
    from ..models.admin_config_nightly_tasks_dto import AdminConfigNightlyTasksDto
    from ..models.admin_config_notifications_dto import AdminConfigNotificationsDto
    from ..models.admin_config_o_auth_dto import AdminConfigOAuthDto
    from ..models.admin_config_passkey_dto import AdminConfigPasskeyDto
    from ..models.admin_config_password_login_dto import AdminConfigPasswordLoginDto
    from ..models.admin_config_reverse_geocoding_dto import AdminConfigReverseGeocodingDto
    from ..models.admin_config_server_dto import AdminConfigServerDto
    from ..models.admin_config_storage_template_dto import AdminConfigStorageTemplateDto
    from ..models.admin_config_templates_dto import AdminConfigTemplatesDto
    from ..models.admin_config_theme_dto import AdminConfigThemeDto
    from ..models.admin_config_trash_dto import AdminConfigTrashDto
    from ..models.admin_config_upload_dto import AdminConfigUploadDto
    from ..models.admin_config_user_dto import AdminConfigUserDto


T = TypeVar("T", bound="AdminConfigDto")


@_attrs_define
class AdminConfigDto:
    """Configuration properties that are visible to the admin

    Attributes:
        backup (AdminConfigBackupsDto):
        ffmpeg (AdminConfigFFmpegDto):
        image (AdminConfigImageDto):
        integrity_checks (AdminConfigIntegrityChecksDto): Integrity checks config
        job (AdminConfigJobDto):
        library (AdminConfigLibraryDto):
        logging (AdminConfigLoggingDto):
        machine_learning (AdminConfigMachineLearningDto):
        map_ (AdminConfigMapDto):
        metadata (AdminConfigMetadataDto):
        new_version_check (AdminConfigNewVersionCheckDto):
        nightly_tasks (AdminConfigNightlyTasksDto):
        notifications (AdminConfigNotificationsDto):
        oauth (AdminConfigOAuthDto):
        passkey (AdminConfigPasskeyDto):
        password_login (AdminConfigPasswordLoginDto):
        reverse_geocoding (AdminConfigReverseGeocodingDto):
        server (AdminConfigServerDto):
        storage_template (AdminConfigStorageTemplateDto):
        templates (AdminConfigTemplatesDto):
        theme (AdminConfigThemeDto):
        trash (AdminConfigTrashDto):
        upload (AdminConfigUploadDto):
        user (AdminConfigUserDto):
    """

    backup: AdminConfigBackupsDto
    ffmpeg: AdminConfigFFmpegDto
    image: AdminConfigImageDto
    integrity_checks: AdminConfigIntegrityChecksDto
    job: AdminConfigJobDto
    library: AdminConfigLibraryDto
    logging: AdminConfigLoggingDto
    machine_learning: AdminConfigMachineLearningDto
    map_: AdminConfigMapDto
    metadata: AdminConfigMetadataDto
    new_version_check: AdminConfigNewVersionCheckDto
    nightly_tasks: AdminConfigNightlyTasksDto
    notifications: AdminConfigNotificationsDto
    oauth: AdminConfigOAuthDto
    passkey: AdminConfigPasskeyDto
    password_login: AdminConfigPasswordLoginDto
    reverse_geocoding: AdminConfigReverseGeocodingDto
    server: AdminConfigServerDto
    storage_template: AdminConfigStorageTemplateDto
    templates: AdminConfigTemplatesDto
    theme: AdminConfigThemeDto
    trash: AdminConfigTrashDto
    upload: AdminConfigUploadDto
    user: AdminConfigUserDto
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        backup = self.backup.to_dict()

        ffmpeg = self.ffmpeg.to_dict()

        image = self.image.to_dict()

        integrity_checks = self.integrity_checks.to_dict()

        job = self.job.to_dict()

        library = self.library.to_dict()

        logging = self.logging.to_dict()

        machine_learning = self.machine_learning.to_dict()

        map_ = self.map_.to_dict()

        metadata = self.metadata.to_dict()

        new_version_check = self.new_version_check.to_dict()

        nightly_tasks = self.nightly_tasks.to_dict()

        notifications = self.notifications.to_dict()

        oauth = self.oauth.to_dict()

        passkey = self.passkey.to_dict()

        password_login = self.password_login.to_dict()

        reverse_geocoding = self.reverse_geocoding.to_dict()

        server = self.server.to_dict()

        storage_template = self.storage_template.to_dict()

        templates = self.templates.to_dict()

        theme = self.theme.to_dict()

        trash = self.trash.to_dict()

        upload = self.upload.to_dict()

        user = self.user.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "backup": backup,
                "ffmpeg": ffmpeg,
                "image": image,
                "integrityChecks": integrity_checks,
                "job": job,
                "library": library,
                "logging": logging,
                "machineLearning": machine_learning,
                "map": map_,
                "metadata": metadata,
                "newVersionCheck": new_version_check,
                "nightlyTasks": nightly_tasks,
                "notifications": notifications,
                "oauth": oauth,
                "passkey": passkey,
                "passwordLogin": password_login,
                "reverseGeocoding": reverse_geocoding,
                "server": server,
                "storageTemplate": storage_template,
                "templates": templates,
                "theme": theme,
                "trash": trash,
                "upload": upload,
                "user": user,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.admin_config_backups_dto import AdminConfigBackupsDto  # noqa: PLC0415
        from ..models.admin_config_f_fmpeg_dto import AdminConfigFFmpegDto  # noqa: PLC0415
        from ..models.admin_config_image_dto import AdminConfigImageDto  # noqa: PLC0415
        from ..models.admin_config_integrity_checks_dto import AdminConfigIntegrityChecksDto  # noqa: PLC0415
        from ..models.admin_config_job_dto import AdminConfigJobDto  # noqa: PLC0415
        from ..models.admin_config_library_dto import AdminConfigLibraryDto  # noqa: PLC0415
        from ..models.admin_config_logging_dto import AdminConfigLoggingDto  # noqa: PLC0415
        from ..models.admin_config_machine_learning_dto import AdminConfigMachineLearningDto  # noqa: PLC0415
        from ..models.admin_config_map_dto import AdminConfigMapDto  # noqa: PLC0415
        from ..models.admin_config_metadata_dto import AdminConfigMetadataDto  # noqa: PLC0415
        from ..models.admin_config_new_version_check_dto import AdminConfigNewVersionCheckDto  # noqa: PLC0415
        from ..models.admin_config_nightly_tasks_dto import AdminConfigNightlyTasksDto  # noqa: PLC0415
        from ..models.admin_config_notifications_dto import AdminConfigNotificationsDto  # noqa: PLC0415
        from ..models.admin_config_o_auth_dto import AdminConfigOAuthDto  # noqa: PLC0415
        from ..models.admin_config_passkey_dto import AdminConfigPasskeyDto  # noqa: PLC0415
        from ..models.admin_config_password_login_dto import AdminConfigPasswordLoginDto  # noqa: PLC0415
        from ..models.admin_config_reverse_geocoding_dto import AdminConfigReverseGeocodingDto  # noqa: PLC0415
        from ..models.admin_config_server_dto import AdminConfigServerDto  # noqa: PLC0415
        from ..models.admin_config_storage_template_dto import AdminConfigStorageTemplateDto  # noqa: PLC0415
        from ..models.admin_config_templates_dto import AdminConfigTemplatesDto  # noqa: PLC0415
        from ..models.admin_config_theme_dto import AdminConfigThemeDto  # noqa: PLC0415
        from ..models.admin_config_trash_dto import AdminConfigTrashDto  # noqa: PLC0415
        from ..models.admin_config_upload_dto import AdminConfigUploadDto  # noqa: PLC0415
        from ..models.admin_config_user_dto import AdminConfigUserDto  # noqa: PLC0415

        d = dict(src_dict)
        backup = AdminConfigBackupsDto.from_dict(d.pop("backup"))

        ffmpeg = AdminConfigFFmpegDto.from_dict(d.pop("ffmpeg"))

        image = AdminConfigImageDto.from_dict(d.pop("image"))

        integrity_checks = AdminConfigIntegrityChecksDto.from_dict(d.pop("integrityChecks"))

        job = AdminConfigJobDto.from_dict(d.pop("job"))

        library = AdminConfigLibraryDto.from_dict(d.pop("library"))

        logging = AdminConfigLoggingDto.from_dict(d.pop("logging"))

        machine_learning = AdminConfigMachineLearningDto.from_dict(d.pop("machineLearning"))

        map_ = AdminConfigMapDto.from_dict(d.pop("map"))

        metadata = AdminConfigMetadataDto.from_dict(d.pop("metadata"))

        new_version_check = AdminConfigNewVersionCheckDto.from_dict(d.pop("newVersionCheck"))

        nightly_tasks = AdminConfigNightlyTasksDto.from_dict(d.pop("nightlyTasks"))

        notifications = AdminConfigNotificationsDto.from_dict(d.pop("notifications"))

        oauth = AdminConfigOAuthDto.from_dict(d.pop("oauth"))

        passkey = AdminConfigPasskeyDto.from_dict(d.pop("passkey"))

        password_login = AdminConfigPasswordLoginDto.from_dict(d.pop("passwordLogin"))

        reverse_geocoding = AdminConfigReverseGeocodingDto.from_dict(d.pop("reverseGeocoding"))

        server = AdminConfigServerDto.from_dict(d.pop("server"))

        storage_template = AdminConfigStorageTemplateDto.from_dict(d.pop("storageTemplate"))

        templates = AdminConfigTemplatesDto.from_dict(d.pop("templates"))

        theme = AdminConfigThemeDto.from_dict(d.pop("theme"))

        trash = AdminConfigTrashDto.from_dict(d.pop("trash"))

        upload = AdminConfigUploadDto.from_dict(d.pop("upload"))

        user = AdminConfigUserDto.from_dict(d.pop("user"))

        admin_config_dto = cls(
            backup=backup,
            ffmpeg=ffmpeg,
            image=image,
            integrity_checks=integrity_checks,
            job=job,
            library=library,
            logging=logging,
            machine_learning=machine_learning,
            map_=map_,
            metadata=metadata,
            new_version_check=new_version_check,
            nightly_tasks=nightly_tasks,
            notifications=notifications,
            oauth=oauth,
            passkey=passkey,
            password_login=password_login,
            reverse_geocoding=reverse_geocoding,
            server=server,
            storage_template=storage_template,
            templates=templates,
            theme=theme,
            trash=trash,
            upload=upload,
            user=user,
        )

        admin_config_dto.additional_properties = d
        return admin_config_dto

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
