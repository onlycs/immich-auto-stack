"""Contains all the data models used in inputs/outputs"""

from .activity_create_dto import ActivityCreateDto
from .activity_response_dto import ActivityResponseDto
from .activity_statistics_response_dto import ActivityStatisticsResponseDto
from .add_users_dto import AddUsersDto
from .admin_config_apprise_dto import AdminConfigAppriseDto
from .admin_config_backups_dto import AdminConfigBackupsDto
from .admin_config_clip_dto import AdminConfigClipDto
from .admin_config_database_backup_dto import AdminConfigDatabaseBackupDto
from .admin_config_dto import AdminConfigDto
from .admin_config_duplicate_detection_dto import AdminConfigDuplicateDetectionDto
from .admin_config_f_fmpeg_dto import AdminConfigFFmpegDto
from .admin_config_f_fmpeg_realtime_dto import AdminConfigFFmpegRealtimeDto
from .admin_config_faces_dto import AdminConfigFacesDto
from .admin_config_facial_recognition_dto import AdminConfigFacialRecognitionDto
from .admin_config_field_dto import AdminConfigFieldDto
from .admin_config_field_source_dto import AdminConfigFieldSourceDto
from .admin_config_generated_fullsize_image_dto import AdminConfigGeneratedFullsizeImageDto
from .admin_config_generated_image_dto import AdminConfigGeneratedImageDto
from .admin_config_image_dto import AdminConfigImageDto
from .admin_config_integrity_checks_dto import AdminConfigIntegrityChecksDto
from .admin_config_integrity_checksum_job_dto import AdminConfigIntegrityChecksumJobDto
from .admin_config_integrity_job_dto import AdminConfigIntegrityJobDto
from .admin_config_job_dto import AdminConfigJobDto
from .admin_config_job_settings_dto import AdminConfigJobSettingsDto
from .admin_config_library_dto import AdminConfigLibraryDto
from .admin_config_library_scan_dto import AdminConfigLibraryScanDto
from .admin_config_library_watch_dto import AdminConfigLibraryWatchDto
from .admin_config_logging_dto import AdminConfigLoggingDto
from .admin_config_machine_learning_availability_checks_dto import AdminConfigMachineLearningAvailabilityChecksDto
from .admin_config_machine_learning_dto import AdminConfigMachineLearningDto
from .admin_config_map_dto import AdminConfigMapDto
from .admin_config_metadata_dto import AdminConfigMetadataDto
from .admin_config_new_version_check_dto import AdminConfigNewVersionCheckDto
from .admin_config_nightly_tasks_dto import AdminConfigNightlyTasksDto
from .admin_config_notifications_dto import AdminConfigNotificationsDto
from .admin_config_o_auth_dto import AdminConfigOAuthDto
from .admin_config_ocr_dto import AdminConfigOcrDto
from .admin_config_passkey_dto import AdminConfigPasskeyDto
from .admin_config_password_login_dto import AdminConfigPasswordLoginDto
from .admin_config_reverse_geocoding_dto import AdminConfigReverseGeocodingDto
from .admin_config_server_dto import AdminConfigServerDto
from .admin_config_smtp_dto import AdminConfigSmtpDto
from .admin_config_smtp_transport_dto import AdminConfigSmtpTransportDto
from .admin_config_storage_template_dto import AdminConfigStorageTemplateDto
from .admin_config_template_emails_dto import AdminConfigTemplateEmailsDto
from .admin_config_templates_dto import AdminConfigTemplatesDto
from .admin_config_theme_dto import AdminConfigThemeDto
from .admin_config_trash_dto import AdminConfigTrashDto
from .admin_config_upload_dto import AdminConfigUploadDto
from .admin_config_user_dto import AdminConfigUserDto
from .admin_onboarding_update_dto import AdminOnboardingUpdateDto
from .album_contribution_response_dto import AlbumContributionResponseDto
from .album_response_dto import AlbumResponseDto
from .album_statistics_response_dto import AlbumStatisticsResponseDto
from .album_user_add_dto import AlbumUserAddDto
from .album_user_create_dto import AlbumUserCreateDto
from .album_user_response_dto import AlbumUserResponseDto
from .album_user_role import AlbumUserRole
from .albums_add_assets_dto import AlbumsAddAssetsDto
from .albums_add_assets_response_dto import AlbumsAddAssetsResponseDto
from .albums_response import AlbumsResponse
from .albums_update import AlbumsUpdate
from .api_key_create_dto import ApiKeyCreateDto
from .api_key_create_response_dto import ApiKeyCreateResponseDto
from .api_key_response_dto import ApiKeyResponseDto
from .api_key_update_dto import ApiKeyUpdateDto
from .apprise_notifications_response import AppriseNotificationsResponse
from .apprise_notifications_update import AppriseNotificationsUpdate
from .apprise_tags_response_dto import AppriseTagsResponseDto
from .asset_bulk_delete_dto import AssetBulkDeleteDto
from .asset_bulk_update_dto import AssetBulkUpdateDto
from .asset_bulk_upload_check_dto import AssetBulkUploadCheckDto
from .asset_bulk_upload_check_item import AssetBulkUploadCheckItem
from .asset_bulk_upload_check_response_dto import AssetBulkUploadCheckResponseDto
from .asset_bulk_upload_check_result import AssetBulkUploadCheckResult
from .asset_copy_dto import AssetCopyDto
from .asset_edit_action import AssetEditAction
from .asset_edit_action_item_dto import AssetEditActionItemDto
from .asset_edit_action_item_response_dto import AssetEditActionItemResponseDto
from .asset_edits_create_dto import AssetEditsCreateDto
from .asset_edits_response_dto import AssetEditsResponseDto
from .asset_face_create_dto import AssetFaceCreateDto
from .asset_face_delete_dto import AssetFaceDeleteDto
from .asset_face_response_dto import AssetFaceResponseDto
from .asset_face_update_dto import AssetFaceUpdateDto
from .asset_face_update_item import AssetFaceUpdateItem
from .asset_file_response_dto import AssetFileResponseDto
from .asset_file_type import AssetFileType
from .asset_id_error_reason import AssetIdErrorReason
from .asset_ids_dto import AssetIdsDto
from .asset_ids_response_dto import AssetIdsResponseDto
from .asset_job_name import AssetJobName
from .asset_jobs_dto import AssetJobsDto
from .asset_media_create_dto import AssetMediaCreateDto
from .asset_media_response_dto import AssetMediaResponseDto
from .asset_media_size import AssetMediaSize
from .asset_media_status import AssetMediaStatus
from .asset_metadata_bulk_delete_dto import AssetMetadataBulkDeleteDto
from .asset_metadata_bulk_delete_item_dto import AssetMetadataBulkDeleteItemDto
from .asset_metadata_bulk_response_dto import AssetMetadataBulkResponseDto
from .asset_metadata_bulk_response_dto_value import AssetMetadataBulkResponseDtoValue
from .asset_metadata_bulk_upsert_dto import AssetMetadataBulkUpsertDto
from .asset_metadata_bulk_upsert_item_dto import AssetMetadataBulkUpsertItemDto
from .asset_metadata_bulk_upsert_item_dto_value import AssetMetadataBulkUpsertItemDtoValue
from .asset_metadata_response_dto import AssetMetadataResponseDto
from .asset_metadata_response_dto_value import AssetMetadataResponseDtoValue
from .asset_metadata_upsert_dto import AssetMetadataUpsertDto
from .asset_metadata_upsert_item_dto import AssetMetadataUpsertItemDto
from .asset_metadata_upsert_item_dto_value import AssetMetadataUpsertItemDtoValue
from .asset_ocr_response_dto import AssetOcrResponseDto
from .asset_order import AssetOrder
from .asset_order_by import AssetOrderBy
from .asset_reject_reason import AssetRejectReason
from .asset_response_dto import AssetResponseDto
from .asset_stack_response_dto import AssetStackResponseDto
from .asset_stats_response_dto import AssetStatsResponseDto
from .asset_type_enum import AssetTypeEnum
from .asset_upload_action import AssetUploadAction
from .asset_visibility import AssetVisibility
from .audio_codec import AudioCodec
from .auth_code_create_dto import AuthCodeCreateDto
from .auth_code_exchange_dto import AuthCodeExchangeDto
from .auth_code_response_dto import AuthCodeResponseDto
from .auth_status_response_dto import AuthStatusResponseDto
from .avatar_update import AvatarUpdate
from .bool_filter import BoolFilter
from .bulk_id_error_reason import BulkIdErrorReason
from .bulk_id_response_dto import BulkIdResponseDto
from .bulk_ids_dto import BulkIdsDto
from .calendar_heatmap_response_dto import CalendarHeatmapResponseDto
from .calendar_heatmap_response_dto_series_item import CalendarHeatmapResponseDtoSeriesItem
from .calendar_heatmap_type import CalendarHeatmapType
from .cast_response import CastResponse
from .cast_update import CastUpdate
from .change_password_dto import ChangePasswordDto
from .cluster_group_request_create_dto import ClusterGroupRequestCreateDto
from .cluster_group_request_response_dto import ClusterGroupRequestResponseDto
from .colorspace import Colorspace
from .config_source import ConfigSource
from .contributor_count_response_dto import ContributorCountResponseDto
from .cq_mode import CQMode
from .create_album_dto import CreateAlbumDto
from .create_library_dto import CreateLibraryDto
from .create_profile_image_dto import CreateProfileImageDto
from .create_profile_image_response_dto import CreateProfileImageResponseDto
from .crop_parameters import CropParameters
from .database_backup_delete_dto import DatabaseBackupDeleteDto
from .database_backup_dto import DatabaseBackupDto
from .database_backup_list_response_dto import DatabaseBackupListResponseDto
from .database_backup_upload_dto import DatabaseBackupUploadDto
from .date_filter import DateFilter
from .date_filter_nullable import DateFilterNullable
from .download_archive_dto import DownloadArchiveDto
from .download_archive_info import DownloadArchiveInfo
from .download_info_dto import DownloadInfoDto
from .download_response import DownloadResponse
from .download_response_dto import DownloadResponseDto
from .download_update import DownloadUpdate
from .duplicate_resolve_dto import DuplicateResolveDto
from .duplicate_resolve_group_dto import DuplicateResolveGroupDto
from .duplicate_response_dto import DuplicateResponseDto
from .email_notifications_response import EmailNotificationsResponse
from .email_notifications_update import EmailNotificationsUpdate
from .email_template import EmailTemplate
from .enum_filter_asset_type import EnumFilterAssetType
from .enum_filter_asset_visibility import EnumFilterAssetVisibility
from .exif_response_dto import ExifResponseDto
from .face_dto import FaceDto
from .folders_response import FoldersResponse
from .folders_update import FoldersUpdate
from .hls_video_resolution import HlsVideoResolution
from .id_filter import IdFilter
from .id_filter_nullable import IdFilterNullable
from .ids_filter import IdsFilter
from .image_effort import ImageEffort
from .image_format import ImageFormat
from .integrity_report import IntegrityReport
from .integrity_report_response_dto import IntegrityReportResponseDto
from .integrity_report_response_dto_items_item import IntegrityReportResponseDtoItemsItem
from .integrity_report_summary_response_dto import IntegrityReportSummaryResponseDto
from .job_create_dto import JobCreateDto
from .job_name import JobName
from .library_response_dto import LibraryResponseDto
from .library_stats_response_dto import LibraryStatsResponseDto
from .license_key_dto import LicenseKeyDto
from .license_response_dto import LicenseResponseDto
from .log_level import LogLevel
from .login_credential_dto import LoginCredentialDto
from .login_response_dto import LoginResponseDto
from .logout_response_dto import LogoutResponseDto
from .maintenance_action import MaintenanceAction
from .maintenance_auth_dto import MaintenanceAuthDto
from .maintenance_detect_install_response_dto import MaintenanceDetectInstallResponseDto
from .maintenance_detect_install_storage_folder_dto import MaintenanceDetectInstallStorageFolderDto
from .maintenance_login_dto import MaintenanceLoginDto
from .maintenance_status_response_dto import MaintenanceStatusResponseDto
from .manual_job_name import ManualJobName
from .map_marker_response_dto import MapMarkerResponseDto
from .map_reverse_geocode_response_dto import MapReverseGeocodeResponseDto
from .memories_response import MemoriesResponse
from .memories_update import MemoriesUpdate
from .memory_create_dto import MemoryCreateDto
from .memory_data_dto import MemoryDataDto
from .memory_response_dto import MemoryResponseDto
from .memory_search_order import MemorySearchOrder
from .memory_statistics_response_dto import MemoryStatisticsResponseDto
from .memory_type import MemoryType
from .memory_type_v1 import MemoryTypeV1
from .memory_update_dto import MemoryUpdateDto
from .merge_person_dto import MergePersonDto
from .metadata_search_dto import MetadataSearchDto
from .mirror_axis import MirrorAxis
from .mirror_parameters import MirrorParameters
from .notification_create_dto import NotificationCreateDto
from .notification_create_dto_data import NotificationCreateDtoData
from .notification_delete_all_dto import NotificationDeleteAllDto
from .notification_dto import NotificationDto
from .notification_dto_data import NotificationDtoData
from .notification_level import NotificationLevel
from .notification_type import NotificationType
from .notification_update_all_dto import NotificationUpdateAllDto
from .notification_update_dto import NotificationUpdateDto
from .number_filter import NumberFilter
from .number_filter_nullable import NumberFilterNullable
from .o_auth_authorize_response_dto import OAuthAuthorizeResponseDto
from .o_auth_backchannel_logout_dto import OAuthBackchannelLogoutDto
from .o_auth_callback_dto import OAuthCallbackDto
from .o_auth_config_dto import OAuthConfigDto
from .o_auth_token_endpoint_auth_method import OAuthTokenEndpointAuthMethod
from .onboarding_dto import OnboardingDto
from .onboarding_response_dto import OnboardingResponseDto
from .partner_create_dto import PartnerCreateDto
from .partner_direction import PartnerDirection
from .partner_response_dto import PartnerResponseDto
from .partner_update_dto import PartnerUpdateDto
from .passkey_authentication_finish_dto import PasskeyAuthenticationFinishDto
from .passkey_authentication_finish_dto_response import PasskeyAuthenticationFinishDtoResponse
from .passkey_authentication_finish_dto_response_response import PasskeyAuthenticationFinishDtoResponseResponse
from .passkey_authentication_options_dto import PasskeyAuthenticationOptionsDto
from .passkey_registration_finish_dto import PasskeyRegistrationFinishDto
from .passkey_registration_options_dto import PasskeyRegistrationOptionsDto
from .passkey_response_dto import PasskeyResponseDto
from .passkey_update_dto import PasskeyUpdateDto
from .people_delete_dto import PeopleDeleteDto
from .people_response import PeopleResponse
from .people_response_dto import PeopleResponseDto
from .people_update import PeopleUpdate
from .people_update_dto import PeopleUpdateDto
from .people_update_item import PeopleUpdateItem
from .people_user_response_dto import PeopleUserResponseDto
from .people_users_upsert_dto import PeopleUsersUpsertDto
from .people_users_upsert_type import PeopleUsersUpsertType
from .permission import Permission
from .person_create_dto import PersonCreateDto
from .person_delete_dto import PersonDeleteDto
from .person_other_response_dto import PersonOtherResponseDto
from .person_response_dto import PersonResponseDto
from .person_statistics_response_dto import PersonStatisticsResponseDto
from .person_update_dto import PersonUpdateDto
from .person_update_strategy import PersonUpdateStrategy
from .person_user_role import PersonUserRole
from .person_users_delete_dto_item import PersonUsersDeleteDtoItem
from .person_users_response_dto_item import PersonUsersResponseDtoItem
from .pin_code_change_dto import PinCodeChangeDto
from .pin_code_reset_dto import PinCodeResetDto
from .pin_code_setup_dto import PinCodeSetupDto
from .places_response_dto import PlacesResponseDto
from .plugin_method_response_dto import PluginMethodResponseDto
from .plugin_method_response_dto_schema import PluginMethodResponseDtoSchema
from .plugin_response_dto import PluginResponseDto
from .plugin_template_response_dto import PluginTemplateResponseDto
from .plugin_template_step_response_dto import PluginTemplateStepResponseDto
from .plugin_template_step_response_dto_config_type_0 import PluginTemplateStepResponseDtoConfigType0
from .public_config_dto import PublicConfigDto
from .public_config_f_fmpeg_dto import PublicConfigFFmpegDto
from .public_config_f_fmpeg_realtime_dto import PublicConfigFFmpegRealtimeDto
from .public_config_map_dto import PublicConfigMapDto
from .public_config_o_auth_dto import PublicConfigOAuthDto
from .public_config_passkey_dto import PublicConfigPasskeyDto
from .public_config_password_login_dto import PublicConfigPasswordLoginDto
from .public_config_server_dto import PublicConfigServerDto
from .purchase_response import PurchaseResponse
from .purchase_update import PurchaseUpdate
from .queue_command import QueueCommand
from .queue_command_dto import QueueCommandDto
from .queue_delete_dto import QueueDeleteDto
from .queue_job_response_dto import QueueJobResponseDto
from .queue_job_response_dto_data import QueueJobResponseDtoData
from .queue_job_status import QueueJobStatus
from .queue_name import QueueName
from .queue_response_dto import QueueResponseDto
from .queue_response_legacy_dto import QueueResponseLegacyDto
from .queue_statistics_dto import QueueStatisticsDto
from .queue_status_legacy_dto import QueueStatusLegacyDto
from .queue_update_dto import QueueUpdateDto
from .queues_response_legacy_dto import QueuesResponseLegacyDto
from .random_search_dto import RandomSearchDto
from .ratings_response import RatingsResponse
from .ratings_update import RatingsUpdate
from .reaction_level import ReactionLevel
from .reaction_type import ReactionType
from .recently_added_response import RecentlyAddedResponse
from .recently_added_update import RecentlyAddedUpdate
from .release_channel import ReleaseChannel
from .release_event_v1 import ReleaseEventV1
from .release_type import ReleaseType
from .resume_upload_upload_complete import ResumeUploadUploadComplete
from .reverse_geocoding_state_response_dto import ReverseGeocodingStateResponseDto
from .rotate_parameters import RotateParameters
from .search_asset_response_dto import SearchAssetResponseDto
from .search_explore_item import SearchExploreItem
from .search_explore_response_dto import SearchExploreResponseDto
from .search_filter import SearchFilter
from .search_filter_branch import SearchFilterBranch
from .search_order import SearchOrder
from .search_order_field import SearchOrderField
from .search_response_dto import SearchResponseDto
from .search_statistics_response_dto import SearchStatisticsResponseDto
from .search_suggestion_type import SearchSuggestionType
from .server_about_response_dto import ServerAboutResponseDto
from .server_apk_links_dto import ServerApkLinksDto
from .server_config_dto import ServerConfigDto
from .server_feature_level import ServerFeatureLevel
from .server_features_dto import ServerFeaturesDto
from .server_media_types_response_dto import ServerMediaTypesResponseDto
from .server_ping_response import ServerPingResponse
from .server_stats_response_dto import ServerStatsResponseDto
from .server_storage_response_dto import ServerStorageResponseDto
from .server_version_history_response_dto import ServerVersionHistoryResponseDto
from .server_version_response_dto import ServerVersionResponseDto
from .session_create_dto import SessionCreateDto
from .session_create_response_dto import SessionCreateResponseDto
from .session_response_dto import SessionResponseDto
from .session_unlock_dto import SessionUnlockDto
from .session_update_dto import SessionUpdateDto
from .set_maintenance_mode_dto import SetMaintenanceModeDto
from .shared_link_create_dto import SharedLinkCreateDto
from .shared_link_edit_dto import SharedLinkEditDto
from .shared_link_login_dto import SharedLinkLoginDto
from .shared_link_response_dto import SharedLinkResponseDto
from .shared_link_type import SharedLinkType
from .shared_links_response import SharedLinksResponse
from .shared_links_update import SharedLinksUpdate
from .sharing_direction import SharingDirection
from .sign_up_dto import SignUpDto
from .smart_search_dto import SmartSearchDto
from .source_type import SourceType
from .stack_create_dto import StackCreateDto
from .stack_response_dto import StackResponseDto
from .stack_update_dto import StackUpdateDto
from .start_upload_upload_complete import StartUploadUploadComplete
from .statistics_search_dto import StatisticsSearchDto
from .storage_folder import StorageFolder
from .storage_template_options_response_dto import StorageTemplateOptionsResponseDto
from .storage_template_preset_dto import StorageTemplatePresetDto
from .storage_template_preview_dto import StorageTemplatePreviewDto
from .storage_template_preview_response_dto import StorageTemplatePreviewResponseDto
from .string_filter import StringFilter
from .string_filter_nullable import StringFilterNullable
from .string_pattern_filter import StringPatternFilter
from .string_similarity_filter import StringSimilarityFilter
from .sync_ack_delete_dto import SyncAckDeleteDto
from .sync_ack_dto import SyncAckDto
from .sync_ack_set_dto import SyncAckSetDto
from .sync_ack_v1 import SyncAckV1
from .sync_album_delete_v1 import SyncAlbumDeleteV1
from .sync_album_to_asset_delete_v1 import SyncAlbumToAssetDeleteV1
from .sync_album_to_asset_v1 import SyncAlbumToAssetV1
from .sync_album_user_delete_v1 import SyncAlbumUserDeleteV1
from .sync_album_user_v1 import SyncAlbumUserV1
from .sync_album_v1 import SyncAlbumV1
from .sync_album_v2 import SyncAlbumV2
from .sync_album_v3 import SyncAlbumV3
from .sync_asset_delete_v1 import SyncAssetDeleteV1
from .sync_asset_edit_delete_v1 import SyncAssetEditDeleteV1
from .sync_asset_edit_v1 import SyncAssetEditV1
from .sync_asset_edit_v1_parameters import SyncAssetEditV1Parameters
from .sync_asset_exif_v1 import SyncAssetExifV1
from .sync_asset_face_delete_v1 import SyncAssetFaceDeleteV1
from .sync_asset_face_v1 import SyncAssetFaceV1
from .sync_asset_face_v3 import SyncAssetFaceV3
from .sync_asset_metadata_delete_v1 import SyncAssetMetadataDeleteV1
from .sync_asset_metadata_v1 import SyncAssetMetadataV1
from .sync_asset_metadata_v1_value import SyncAssetMetadataV1Value
from .sync_asset_ocr_delete_v1 import SyncAssetOcrDeleteV1
from .sync_asset_ocr_v1 import SyncAssetOcrV1
from .sync_asset_v1 import SyncAssetV1
from .sync_asset_v2 import SyncAssetV2
from .sync_auth_user_v1 import SyncAuthUserV1
from .sync_auth_user_v2 import SyncAuthUserV2
from .sync_complete_v1 import SyncCompleteV1
from .sync_entity_type import SyncEntityType
from .sync_memory_asset_delete_v1 import SyncMemoryAssetDeleteV1
from .sync_memory_asset_v1 import SyncMemoryAssetV1
from .sync_memory_delete_v1 import SyncMemoryDeleteV1
from .sync_memory_v1 import SyncMemoryV1
from .sync_memory_v1_data import SyncMemoryV1Data
from .sync_memory_v2 import SyncMemoryV2
from .sync_memory_v2_data import SyncMemoryV2Data
from .sync_partner_delete_v1 import SyncPartnerDeleteV1
from .sync_partner_v1 import SyncPartnerV1
from .sync_pending_reset_v1 import SyncPendingResetV1
from .sync_person_delete_v1 import SyncPersonDeleteV1
from .sync_person_v1 import SyncPersonV1
from .sync_request_type import SyncRequestType
from .sync_reset_v1 import SyncResetV1
from .sync_stack_delete_v1 import SyncStackDeleteV1
from .sync_stack_v1 import SyncStackV1
from .sync_stream_dto import SyncStreamDto
from .sync_user_delete_v1 import SyncUserDeleteV1
from .sync_user_metadata_delete_v1 import SyncUserMetadataDeleteV1
from .sync_user_metadata_v1 import SyncUserMetadataV1
from .sync_user_metadata_v1_value import SyncUserMetadataV1Value
from .sync_user_v1 import SyncUserV1
from .system_config_template_storage_option_dto import SystemConfigTemplateStorageOptionDto
from .tag_bulk_assets_dto import TagBulkAssetsDto
from .tag_bulk_assets_response_dto import TagBulkAssetsResponseDto
from .tag_create_dto import TagCreateDto
from .tag_response_dto import TagResponseDto
from .tag_update_dto import TagUpdateDto
from .tag_upsert_dto import TagUpsertDto
from .tags_for_assets_dto import TagsForAssetsDto
from .tags_for_assets_response_dto import TagsForAssetsResponseDto
from .tags_response import TagsResponse
from .tags_update import TagsUpdate
from .template_dto import TemplateDto
from .template_response_dto import TemplateResponseDto
from .test_email_response_dto import TestEmailResponseDto
from .time_bucket_asset_response_dto import TimeBucketAssetResponseDto
from .time_buckets_response_dto import TimeBucketsResponseDto
from .tone_mapping import ToneMapping
from .transcode_hw_accel import TranscodeHWAccel
from .transcode_policy import TranscodePolicy
from .trash_response_dto import TrashResponseDto
from .update_album_dto import UpdateAlbumDto
from .update_album_user_dto import UpdateAlbumUserDto
from .update_asset_dto import UpdateAssetDto
from .update_library_dto import UpdateLibraryDto
from .upload_asset_data import UploadAssetData
from .usage_by_user_dto import UsageByUserDto
from .user_admin_create_dto import UserAdminCreateDto
from .user_admin_delete_dto import UserAdminDeleteDto
from .user_admin_response_dto import UserAdminResponseDto
from .user_admin_update_dto import UserAdminUpdateDto
from .user_avatar_color import UserAvatarColor
from .user_config_apprise_dto import UserConfigAppriseDto
from .user_config_clip_dto import UserConfigClipDto
from .user_config_dto import UserConfigDto
from .user_config_duplicate_detection_dto import UserConfigDuplicateDetectionDto
from .user_config_f_fmpeg_dto import UserConfigFFmpegDto
from .user_config_f_fmpeg_realtime_dto import UserConfigFFmpegRealtimeDto
from .user_config_facial_recognition_dto import UserConfigFacialRecognitionDto
from .user_config_generated_fullsize_image_dto import UserConfigGeneratedFullsizeImageDto
from .user_config_generated_image_dto import UserConfigGeneratedImageDto
from .user_config_image_dto import UserConfigImageDto
from .user_config_machine_learning_dto import UserConfigMachineLearningDto
from .user_config_map_dto import UserConfigMapDto
from .user_config_notifications_dto import UserConfigNotificationsDto
from .user_config_o_auth_dto import UserConfigOAuthDto
from .user_config_ocr_dto import UserConfigOcrDto
from .user_config_passkey_dto import UserConfigPasskeyDto
from .user_config_password_login_dto import UserConfigPasswordLoginDto
from .user_config_reverse_geocoding_dto import UserConfigReverseGeocodingDto
from .user_config_server_dto import UserConfigServerDto
from .user_config_smtp_dto import UserConfigSmtpDto
from .user_config_trash_dto import UserConfigTrashDto
from .user_config_user_dto import UserConfigUserDto
from .user_license import UserLicense
from .user_metadata_key import UserMetadataKey
from .user_preferences_response_dto import UserPreferencesResponseDto
from .user_preferences_update_dto import UserPreferencesUpdateDto
from .user_response_dto import UserResponseDto
from .user_status import UserStatus
from .user_update_me_dto import UserUpdateMeDto
from .validate_access_token_response_dto import ValidateAccessTokenResponseDto
from .validate_library_dto import ValidateLibraryDto
from .validate_library_import_path_response_dto import ValidateLibraryImportPathResponseDto
from .validate_library_response_dto import ValidateLibraryResponseDto
from .validation_error_response_dto import ValidationErrorResponseDto
from .validation_format import ValidationFormat
from .validation_issue_code import ValidationIssueCode
from .validation_issue_dto import ValidationIssueDto
from .version_check_state_response_dto import VersionCheckStateResponseDto
from .video_codec import VideoCodec
from .video_container import VideoContainer
from .workflow_create_dto import WorkflowCreateDto
from .workflow_log_entry_dto import WorkflowLogEntryDto
from .workflow_log_entry_dto_last_step import WorkflowLogEntryDtoLastStep
from .workflow_response_dto import WorkflowResponseDto
from .workflow_result import WorkflowResult
from .workflow_share_response_dto import WorkflowShareResponseDto
from .workflow_share_step_dto import WorkflowShareStepDto
from .workflow_share_step_dto_config_type_0 import WorkflowShareStepDtoConfigType0
from .workflow_step_dto import WorkflowStepDto
from .workflow_step_dto_config_type_0 import WorkflowStepDtoConfigType0
from .workflow_trigger import WorkflowTrigger
from .workflow_trigger_response_dto import WorkflowTriggerResponseDto
from .workflow_type import WorkflowType
from .workflow_update_dto import WorkflowUpdateDto

__all__ = (
    "ActivityCreateDto",
    "ActivityResponseDto",
    "ActivityStatisticsResponseDto",
    "AddUsersDto",
    "AdminConfigAppriseDto",
    "AdminConfigBackupsDto",
    "AdminConfigClipDto",
    "AdminConfigDatabaseBackupDto",
    "AdminConfigDto",
    "AdminConfigDuplicateDetectionDto",
    "AdminConfigFacesDto",
    "AdminConfigFacialRecognitionDto",
    "AdminConfigFFmpegDto",
    "AdminConfigFFmpegRealtimeDto",
    "AdminConfigFieldDto",
    "AdminConfigFieldSourceDto",
    "AdminConfigGeneratedFullsizeImageDto",
    "AdminConfigGeneratedImageDto",
    "AdminConfigImageDto",
    "AdminConfigIntegrityChecksDto",
    "AdminConfigIntegrityChecksumJobDto",
    "AdminConfigIntegrityJobDto",
    "AdminConfigJobDto",
    "AdminConfigJobSettingsDto",
    "AdminConfigLibraryDto",
    "AdminConfigLibraryScanDto",
    "AdminConfigLibraryWatchDto",
    "AdminConfigLoggingDto",
    "AdminConfigMachineLearningAvailabilityChecksDto",
    "AdminConfigMachineLearningDto",
    "AdminConfigMapDto",
    "AdminConfigMetadataDto",
    "AdminConfigNewVersionCheckDto",
    "AdminConfigNightlyTasksDto",
    "AdminConfigNotificationsDto",
    "AdminConfigOAuthDto",
    "AdminConfigOcrDto",
    "AdminConfigPasskeyDto",
    "AdminConfigPasswordLoginDto",
    "AdminConfigReverseGeocodingDto",
    "AdminConfigServerDto",
    "AdminConfigSmtpDto",
    "AdminConfigSmtpTransportDto",
    "AdminConfigStorageTemplateDto",
    "AdminConfigTemplateEmailsDto",
    "AdminConfigTemplatesDto",
    "AdminConfigThemeDto",
    "AdminConfigTrashDto",
    "AdminConfigUploadDto",
    "AdminConfigUserDto",
    "AdminOnboardingUpdateDto",
    "AlbumContributionResponseDto",
    "AlbumResponseDto",
    "AlbumsAddAssetsDto",
    "AlbumsAddAssetsResponseDto",
    "AlbumsResponse",
    "AlbumStatisticsResponseDto",
    "AlbumsUpdate",
    "AlbumUserAddDto",
    "AlbumUserCreateDto",
    "AlbumUserResponseDto",
    "AlbumUserRole",
    "ApiKeyCreateDto",
    "ApiKeyCreateResponseDto",
    "ApiKeyResponseDto",
    "ApiKeyUpdateDto",
    "AppriseNotificationsResponse",
    "AppriseNotificationsUpdate",
    "AppriseTagsResponseDto",
    "AssetBulkDeleteDto",
    "AssetBulkUpdateDto",
    "AssetBulkUploadCheckDto",
    "AssetBulkUploadCheckItem",
    "AssetBulkUploadCheckResponseDto",
    "AssetBulkUploadCheckResult",
    "AssetCopyDto",
    "AssetEditAction",
    "AssetEditActionItemDto",
    "AssetEditActionItemResponseDto",
    "AssetEditsCreateDto",
    "AssetEditsResponseDto",
    "AssetFaceCreateDto",
    "AssetFaceDeleteDto",
    "AssetFaceResponseDto",
    "AssetFaceUpdateDto",
    "AssetFaceUpdateItem",
    "AssetFileResponseDto",
    "AssetFileType",
    "AssetIdErrorReason",
    "AssetIdsDto",
    "AssetIdsResponseDto",
    "AssetJobName",
    "AssetJobsDto",
    "AssetMediaCreateDto",
    "AssetMediaResponseDto",
    "AssetMediaSize",
    "AssetMediaStatus",
    "AssetMetadataBulkDeleteDto",
    "AssetMetadataBulkDeleteItemDto",
    "AssetMetadataBulkResponseDto",
    "AssetMetadataBulkResponseDtoValue",
    "AssetMetadataBulkUpsertDto",
    "AssetMetadataBulkUpsertItemDto",
    "AssetMetadataBulkUpsertItemDtoValue",
    "AssetMetadataResponseDto",
    "AssetMetadataResponseDtoValue",
    "AssetMetadataUpsertDto",
    "AssetMetadataUpsertItemDto",
    "AssetMetadataUpsertItemDtoValue",
    "AssetOcrResponseDto",
    "AssetOrder",
    "AssetOrderBy",
    "AssetRejectReason",
    "AssetResponseDto",
    "AssetStackResponseDto",
    "AssetStatsResponseDto",
    "AssetTypeEnum",
    "AssetUploadAction",
    "AssetVisibility",
    "AudioCodec",
    "AuthCodeCreateDto",
    "AuthCodeExchangeDto",
    "AuthCodeResponseDto",
    "AuthStatusResponseDto",
    "AvatarUpdate",
    "BoolFilter",
    "BulkIdErrorReason",
    "BulkIdResponseDto",
    "BulkIdsDto",
    "CalendarHeatmapResponseDto",
    "CalendarHeatmapResponseDtoSeriesItem",
    "CalendarHeatmapType",
    "CastResponse",
    "CastUpdate",
    "ChangePasswordDto",
    "ClusterGroupRequestCreateDto",
    "ClusterGroupRequestResponseDto",
    "Colorspace",
    "ConfigSource",
    "ContributorCountResponseDto",
    "CQMode",
    "CreateAlbumDto",
    "CreateLibraryDto",
    "CreateProfileImageDto",
    "CreateProfileImageResponseDto",
    "CropParameters",
    "DatabaseBackupDeleteDto",
    "DatabaseBackupDto",
    "DatabaseBackupListResponseDto",
    "DatabaseBackupUploadDto",
    "DateFilter",
    "DateFilterNullable",
    "DownloadArchiveDto",
    "DownloadArchiveInfo",
    "DownloadInfoDto",
    "DownloadResponse",
    "DownloadResponseDto",
    "DownloadUpdate",
    "DuplicateResolveDto",
    "DuplicateResolveGroupDto",
    "DuplicateResponseDto",
    "EmailNotificationsResponse",
    "EmailNotificationsUpdate",
    "EmailTemplate",
    "EnumFilterAssetType",
    "EnumFilterAssetVisibility",
    "ExifResponseDto",
    "FaceDto",
    "FoldersResponse",
    "FoldersUpdate",
    "HlsVideoResolution",
    "IdFilter",
    "IdFilterNullable",
    "IdsFilter",
    "ImageEffort",
    "ImageFormat",
    "IntegrityReport",
    "IntegrityReportResponseDto",
    "IntegrityReportResponseDtoItemsItem",
    "IntegrityReportSummaryResponseDto",
    "JobCreateDto",
    "JobName",
    "LibraryResponseDto",
    "LibraryStatsResponseDto",
    "LicenseKeyDto",
    "LicenseResponseDto",
    "LoginCredentialDto",
    "LoginResponseDto",
    "LogLevel",
    "LogoutResponseDto",
    "MaintenanceAction",
    "MaintenanceAuthDto",
    "MaintenanceDetectInstallResponseDto",
    "MaintenanceDetectInstallStorageFolderDto",
    "MaintenanceLoginDto",
    "MaintenanceStatusResponseDto",
    "ManualJobName",
    "MapMarkerResponseDto",
    "MapReverseGeocodeResponseDto",
    "MemoriesResponse",
    "MemoriesUpdate",
    "MemoryCreateDto",
    "MemoryDataDto",
    "MemoryResponseDto",
    "MemorySearchOrder",
    "MemoryStatisticsResponseDto",
    "MemoryType",
    "MemoryTypeV1",
    "MemoryUpdateDto",
    "MergePersonDto",
    "MetadataSearchDto",
    "MirrorAxis",
    "MirrorParameters",
    "NotificationCreateDto",
    "NotificationCreateDtoData",
    "NotificationDeleteAllDto",
    "NotificationDto",
    "NotificationDtoData",
    "NotificationLevel",
    "NotificationType",
    "NotificationUpdateAllDto",
    "NotificationUpdateDto",
    "NumberFilter",
    "NumberFilterNullable",
    "OAuthAuthorizeResponseDto",
    "OAuthBackchannelLogoutDto",
    "OAuthCallbackDto",
    "OAuthConfigDto",
    "OAuthTokenEndpointAuthMethod",
    "OnboardingDto",
    "OnboardingResponseDto",
    "PartnerCreateDto",
    "PartnerDirection",
    "PartnerResponseDto",
    "PartnerUpdateDto",
    "PasskeyAuthenticationFinishDto",
    "PasskeyAuthenticationFinishDtoResponse",
    "PasskeyAuthenticationFinishDtoResponseResponse",
    "PasskeyAuthenticationOptionsDto",
    "PasskeyRegistrationFinishDto",
    "PasskeyRegistrationOptionsDto",
    "PasskeyResponseDto",
    "PasskeyUpdateDto",
    "PeopleDeleteDto",
    "PeopleResponse",
    "PeopleResponseDto",
    "PeopleUpdate",
    "PeopleUpdateDto",
    "PeopleUpdateItem",
    "PeopleUserResponseDto",
    "PeopleUsersUpsertDto",
    "PeopleUsersUpsertType",
    "Permission",
    "PersonCreateDto",
    "PersonDeleteDto",
    "PersonOtherResponseDto",
    "PersonResponseDto",
    "PersonStatisticsResponseDto",
    "PersonUpdateDto",
    "PersonUpdateStrategy",
    "PersonUserRole",
    "PersonUsersDeleteDtoItem",
    "PersonUsersResponseDtoItem",
    "PinCodeChangeDto",
    "PinCodeResetDto",
    "PinCodeSetupDto",
    "PlacesResponseDto",
    "PluginMethodResponseDto",
    "PluginMethodResponseDtoSchema",
    "PluginResponseDto",
    "PluginTemplateResponseDto",
    "PluginTemplateStepResponseDto",
    "PluginTemplateStepResponseDtoConfigType0",
    "PublicConfigDto",
    "PublicConfigFFmpegDto",
    "PublicConfigFFmpegRealtimeDto",
    "PublicConfigMapDto",
    "PublicConfigOAuthDto",
    "PublicConfigPasskeyDto",
    "PublicConfigPasswordLoginDto",
    "PublicConfigServerDto",
    "PurchaseResponse",
    "PurchaseUpdate",
    "QueueCommand",
    "QueueCommandDto",
    "QueueDeleteDto",
    "QueueJobResponseDto",
    "QueueJobResponseDtoData",
    "QueueJobStatus",
    "QueueName",
    "QueueResponseDto",
    "QueueResponseLegacyDto",
    "QueuesResponseLegacyDto",
    "QueueStatisticsDto",
    "QueueStatusLegacyDto",
    "QueueUpdateDto",
    "RandomSearchDto",
    "RatingsResponse",
    "RatingsUpdate",
    "ReactionLevel",
    "ReactionType",
    "RecentlyAddedResponse",
    "RecentlyAddedUpdate",
    "ReleaseChannel",
    "ReleaseEventV1",
    "ReleaseType",
    "ResumeUploadUploadComplete",
    "ReverseGeocodingStateResponseDto",
    "RotateParameters",
    "SearchAssetResponseDto",
    "SearchExploreItem",
    "SearchExploreResponseDto",
    "SearchFilter",
    "SearchFilterBranch",
    "SearchOrder",
    "SearchOrderField",
    "SearchResponseDto",
    "SearchStatisticsResponseDto",
    "SearchSuggestionType",
    "ServerAboutResponseDto",
    "ServerApkLinksDto",
    "ServerConfigDto",
    "ServerFeatureLevel",
    "ServerFeaturesDto",
    "ServerMediaTypesResponseDto",
    "ServerPingResponse",
    "ServerStatsResponseDto",
    "ServerStorageResponseDto",
    "ServerVersionHistoryResponseDto",
    "ServerVersionResponseDto",
    "SessionCreateDto",
    "SessionCreateResponseDto",
    "SessionResponseDto",
    "SessionUnlockDto",
    "SessionUpdateDto",
    "SetMaintenanceModeDto",
    "SharedLinkCreateDto",
    "SharedLinkEditDto",
    "SharedLinkLoginDto",
    "SharedLinkResponseDto",
    "SharedLinksResponse",
    "SharedLinksUpdate",
    "SharedLinkType",
    "SharingDirection",
    "SignUpDto",
    "SmartSearchDto",
    "SourceType",
    "StackCreateDto",
    "StackResponseDto",
    "StackUpdateDto",
    "StartUploadUploadComplete",
    "StatisticsSearchDto",
    "StorageFolder",
    "StorageTemplateOptionsResponseDto",
    "StorageTemplatePresetDto",
    "StorageTemplatePreviewDto",
    "StorageTemplatePreviewResponseDto",
    "StringFilter",
    "StringFilterNullable",
    "StringPatternFilter",
    "StringSimilarityFilter",
    "SyncAckDeleteDto",
    "SyncAckDto",
    "SyncAckSetDto",
    "SyncAckV1",
    "SyncAlbumDeleteV1",
    "SyncAlbumToAssetDeleteV1",
    "SyncAlbumToAssetV1",
    "SyncAlbumUserDeleteV1",
    "SyncAlbumUserV1",
    "SyncAlbumV1",
    "SyncAlbumV2",
    "SyncAlbumV3",
    "SyncAssetDeleteV1",
    "SyncAssetEditDeleteV1",
    "SyncAssetEditV1",
    "SyncAssetEditV1Parameters",
    "SyncAssetExifV1",
    "SyncAssetFaceDeleteV1",
    "SyncAssetFaceV1",
    "SyncAssetFaceV3",
    "SyncAssetMetadataDeleteV1",
    "SyncAssetMetadataV1",
    "SyncAssetMetadataV1Value",
    "SyncAssetOcrDeleteV1",
    "SyncAssetOcrV1",
    "SyncAssetV1",
    "SyncAssetV2",
    "SyncAuthUserV1",
    "SyncAuthUserV2",
    "SyncCompleteV1",
    "SyncEntityType",
    "SyncMemoryAssetDeleteV1",
    "SyncMemoryAssetV1",
    "SyncMemoryDeleteV1",
    "SyncMemoryV1",
    "SyncMemoryV1Data",
    "SyncMemoryV2",
    "SyncMemoryV2Data",
    "SyncPartnerDeleteV1",
    "SyncPartnerV1",
    "SyncPendingResetV1",
    "SyncPersonDeleteV1",
    "SyncPersonV1",
    "SyncRequestType",
    "SyncResetV1",
    "SyncStackDeleteV1",
    "SyncStackV1",
    "SyncStreamDto",
    "SyncUserDeleteV1",
    "SyncUserMetadataDeleteV1",
    "SyncUserMetadataV1",
    "SyncUserMetadataV1Value",
    "SyncUserV1",
    "SystemConfigTemplateStorageOptionDto",
    "TagBulkAssetsDto",
    "TagBulkAssetsResponseDto",
    "TagCreateDto",
    "TagResponseDto",
    "TagsForAssetsDto",
    "TagsForAssetsResponseDto",
    "TagsResponse",
    "TagsUpdate",
    "TagUpdateDto",
    "TagUpsertDto",
    "TemplateDto",
    "TemplateResponseDto",
    "TestEmailResponseDto",
    "TimeBucketAssetResponseDto",
    "TimeBucketsResponseDto",
    "ToneMapping",
    "TranscodeHWAccel",
    "TranscodePolicy",
    "TrashResponseDto",
    "UpdateAlbumDto",
    "UpdateAlbumUserDto",
    "UpdateAssetDto",
    "UpdateLibraryDto",
    "UploadAssetData",
    "UsageByUserDto",
    "UserAdminCreateDto",
    "UserAdminDeleteDto",
    "UserAdminResponseDto",
    "UserAdminUpdateDto",
    "UserAvatarColor",
    "UserConfigAppriseDto",
    "UserConfigClipDto",
    "UserConfigDto",
    "UserConfigDuplicateDetectionDto",
    "UserConfigFacialRecognitionDto",
    "UserConfigFFmpegDto",
    "UserConfigFFmpegRealtimeDto",
    "UserConfigGeneratedFullsizeImageDto",
    "UserConfigGeneratedImageDto",
    "UserConfigImageDto",
    "UserConfigMachineLearningDto",
    "UserConfigMapDto",
    "UserConfigNotificationsDto",
    "UserConfigOAuthDto",
    "UserConfigOcrDto",
    "UserConfigPasskeyDto",
    "UserConfigPasswordLoginDto",
    "UserConfigReverseGeocodingDto",
    "UserConfigServerDto",
    "UserConfigSmtpDto",
    "UserConfigTrashDto",
    "UserConfigUserDto",
    "UserLicense",
    "UserMetadataKey",
    "UserPreferencesResponseDto",
    "UserPreferencesUpdateDto",
    "UserResponseDto",
    "UserStatus",
    "UserUpdateMeDto",
    "ValidateAccessTokenResponseDto",
    "ValidateLibraryDto",
    "ValidateLibraryImportPathResponseDto",
    "ValidateLibraryResponseDto",
    "ValidationErrorResponseDto",
    "ValidationFormat",
    "ValidationIssueCode",
    "ValidationIssueDto",
    "VersionCheckStateResponseDto",
    "VideoCodec",
    "VideoContainer",
    "WorkflowCreateDto",
    "WorkflowLogEntryDto",
    "WorkflowLogEntryDtoLastStep",
    "WorkflowResponseDto",
    "WorkflowResult",
    "WorkflowShareResponseDto",
    "WorkflowShareStepDto",
    "WorkflowShareStepDtoConfigType0",
    "WorkflowStepDto",
    "WorkflowStepDtoConfigType0",
    "WorkflowTrigger",
    "WorkflowTriggerResponseDto",
    "WorkflowType",
    "WorkflowUpdateDto",
)
