from enum import StrEnum


class SyncRequestType(StrEnum):
    ALBUMASSETEXIFSV1 = "AlbumAssetExifsV1"
    ALBUMASSETSV1 = "AlbumAssetsV1"
    ALBUMASSETSV2 = "AlbumAssetsV2"
    ALBUMSV1 = "AlbumsV1"
    ALBUMSV2 = "AlbumsV2"
    ALBUMTOASSETSV1 = "AlbumToAssetsV1"
    ALBUMUSERSV1 = "AlbumUsersV1"
    ASSETEDITSV1 = "AssetEditsV1"
    ASSETEXIFSV1 = "AssetExifsV1"
    ASSETFACESV1 = "AssetFacesV1"
    ASSETFACESV2 = "AssetFacesV2"
    ASSETFACESV3 = "AssetFacesV3"
    ASSETMETADATAV1 = "AssetMetadataV1"
    ASSETOCRV1 = "AssetOcrV1"
    ASSETSV1 = "AssetsV1"
    ASSETSV2 = "AssetsV2"
    AUTHUSERSV1 = "AuthUsersV1"
    AUTHUSERSV2 = "AuthUsersV2"
    MEMORIESV1 = "MemoriesV1"
    MEMORIESV2 = "MemoriesV2"
    MEMORYTOASSETSV1 = "MemoryToAssetsV1"
    MEMORYTOASSETSV2 = "MemoryToAssetsV2"
    PARTNERASSETEXIFSV1 = "PartnerAssetExifsV1"
    PARTNERASSETSV1 = "PartnerAssetsV1"
    PARTNERASSETSV2 = "PartnerAssetsV2"
    PARTNERSTACKSV1 = "PartnerStacksV1"
    PARTNERSV1 = "PartnersV1"
    PEOPLEV1 = "PeopleV1"
    STACKSV1 = "StacksV1"
    USERMETADATAV1 = "UserMetadataV1"
    USERSV1 = "UsersV1"

    def __str__(self) -> str:
        return str(self.value)
