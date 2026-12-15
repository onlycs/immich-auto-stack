from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.o_auth_token_endpoint_auth_method import OAuthTokenEndpointAuthMethod
from ..types import UNSET, Unset

T = TypeVar("T", bound="AdminConfigOAuthDto")


@_attrs_define
class AdminConfigOAuthDto:
    """
    Attributes:
        allow_insecure_requests (bool): Allow insecure requests
        auto_launch (bool): Auto launch
        auto_register (bool): Auto register
        button_text (str): Button text
        client_id (str): Client ID
        client_secret (str): Client secret
        default_storage_quota (int | None): Default storage quota
        enabled (bool): Enabled
        end_session_endpoint (str): End session endpoint
        issuer_url (str): Issuer URL
        mobile_override_enabled (bool): Mobile override enabled
        mobile_redirect_uri (str): Mobile redirect URI (set to empty string to disable)
        profile_signing_algorithm (str): Profile signing algorithm
        prompt (str): OAuth prompt parameter (e.g. select_account, login, consent)
        role_claim (str): Role claim
        scope (str): Scope
        signing_algorithm (str): Signing algorithm
        storage_label_claim (str): Storage label claim
        storage_quota_claim (str): Storage quota claim
        timeout (int): Timeout
        token_endpoint_auth_method (OAuthTokenEndpointAuthMethod): OAuth token endpoint auth method
        account_management_url (str | Unset): Account management URL Default: ''.
    """

    allow_insecure_requests: bool
    auto_launch: bool
    auto_register: bool
    button_text: str
    client_id: str
    client_secret: str
    default_storage_quota: int | None
    enabled: bool
    end_session_endpoint: str
    issuer_url: str
    mobile_override_enabled: bool
    mobile_redirect_uri: str
    profile_signing_algorithm: str
    prompt: str
    role_claim: str
    scope: str
    signing_algorithm: str
    storage_label_claim: str
    storage_quota_claim: str
    timeout: int
    token_endpoint_auth_method: OAuthTokenEndpointAuthMethod
    account_management_url: str | Unset = ""
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        allow_insecure_requests = self.allow_insecure_requests

        auto_launch = self.auto_launch

        auto_register = self.auto_register

        button_text = self.button_text

        client_id = self.client_id

        client_secret = self.client_secret

        default_storage_quota: int | None
        default_storage_quota = self.default_storage_quota

        enabled = self.enabled

        end_session_endpoint = self.end_session_endpoint

        issuer_url = self.issuer_url

        mobile_override_enabled = self.mobile_override_enabled

        mobile_redirect_uri = self.mobile_redirect_uri

        profile_signing_algorithm = self.profile_signing_algorithm

        prompt = self.prompt

        role_claim = self.role_claim

        scope = self.scope

        signing_algorithm = self.signing_algorithm

        storage_label_claim = self.storage_label_claim

        storage_quota_claim = self.storage_quota_claim

        timeout = self.timeout

        token_endpoint_auth_method = self.token_endpoint_auth_method.value

        account_management_url = self.account_management_url

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "allowInsecureRequests": allow_insecure_requests,
                "autoLaunch": auto_launch,
                "autoRegister": auto_register,
                "buttonText": button_text,
                "clientId": client_id,
                "clientSecret": client_secret,
                "defaultStorageQuota": default_storage_quota,
                "enabled": enabled,
                "endSessionEndpoint": end_session_endpoint,
                "issuerUrl": issuer_url,
                "mobileOverrideEnabled": mobile_override_enabled,
                "mobileRedirectUri": mobile_redirect_uri,
                "profileSigningAlgorithm": profile_signing_algorithm,
                "prompt": prompt,
                "roleClaim": role_claim,
                "scope": scope,
                "signingAlgorithm": signing_algorithm,
                "storageLabelClaim": storage_label_claim,
                "storageQuotaClaim": storage_quota_claim,
                "timeout": timeout,
                "tokenEndpointAuthMethod": token_endpoint_auth_method,
            }
        )
        if account_management_url is not UNSET:
            field_dict["accountManagementUrl"] = account_management_url

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        allow_insecure_requests = d.pop("allowInsecureRequests")

        auto_launch = d.pop("autoLaunch")

        auto_register = d.pop("autoRegister")

        button_text = d.pop("buttonText")

        client_id = d.pop("clientId")

        client_secret = d.pop("clientSecret")

        def _parse_default_storage_quota(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        default_storage_quota = _parse_default_storage_quota(d.pop("defaultStorageQuota"))

        enabled = d.pop("enabled")

        end_session_endpoint = d.pop("endSessionEndpoint")

        issuer_url = d.pop("issuerUrl")

        mobile_override_enabled = d.pop("mobileOverrideEnabled")

        mobile_redirect_uri = d.pop("mobileRedirectUri")

        profile_signing_algorithm = d.pop("profileSigningAlgorithm")

        prompt = d.pop("prompt")

        role_claim = d.pop("roleClaim")

        scope = d.pop("scope")

        signing_algorithm = d.pop("signingAlgorithm")

        storage_label_claim = d.pop("storageLabelClaim")

        storage_quota_claim = d.pop("storageQuotaClaim")

        timeout = d.pop("timeout")

        token_endpoint_auth_method = OAuthTokenEndpointAuthMethod(d.pop("tokenEndpointAuthMethod"))

        account_management_url = d.pop("accountManagementUrl", UNSET)

        admin_config_o_auth_dto = cls(
            allow_insecure_requests=allow_insecure_requests,
            auto_launch=auto_launch,
            auto_register=auto_register,
            button_text=button_text,
            client_id=client_id,
            client_secret=client_secret,
            default_storage_quota=default_storage_quota,
            enabled=enabled,
            end_session_endpoint=end_session_endpoint,
            issuer_url=issuer_url,
            mobile_override_enabled=mobile_override_enabled,
            mobile_redirect_uri=mobile_redirect_uri,
            profile_signing_algorithm=profile_signing_algorithm,
            prompt=prompt,
            role_claim=role_claim,
            scope=scope,
            signing_algorithm=signing_algorithm,
            storage_label_claim=storage_label_claim,
            storage_quota_claim=storage_quota_claim,
            timeout=timeout,
            token_endpoint_auth_method=token_endpoint_auth_method,
            account_management_url=account_management_url,
        )

        admin_config_o_auth_dto.additional_properties = d
        return admin_config_o_auth_dto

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
