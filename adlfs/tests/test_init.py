import fsspec
import pytest

from adlfs import AzureBlobFile, AzureBlobFileSystem
from adlfs.tests.constants import ADL_GEN1_ERROR_MSG


def test_adl_protocol_attribute_error():
    with pytest.raises(
        AttributeError,
        match=ADL_GEN1_ERROR_MSG,
    ):
        fsspec.filesystem("adl")


def test_adl_get_filesystem_class_attribute_error():
    with pytest.raises(
        AttributeError,
        match=ADL_GEN1_ERROR_MSG,
    ):
        fsspec.get_filesystem_class("adl")


def test_adl_open_attribute_error():
    with pytest.raises(
        AttributeError,
        match=ADL_GEN1_ERROR_MSG,
    ):
        fsspec.open("adl://container/path/file.txt")


def test_gen1_class_attribute_error():
    import adlfs

    with pytest.raises(
        AttributeError,
        match=ADL_GEN1_ERROR_MSG,
    ):
        adlfs.AzureDatalakeFileSystem


def test_known_attributes():
    import adlfs

    assert adlfs.AzureBlobFileSystem is AzureBlobFileSystem
    assert adlfs.AzureBlobFile is AzureBlobFile


def test_getattr_unknown_attribute():
    import adlfs

    with pytest.raises(
        AttributeError, match="module 'adlfs' has no attribute 'unknown_attribute'"
    ):
        getattr(adlfs, "unknown_attribute")


def _mock_do_connect(mocker):
    def _fake_connect(self):
        self.service_client = mocker.AsyncMock()

    return mocker.patch.object(
        AzureBlobFileSystem, "do_connect", autospec=True, side_effect=_fake_connect
    )


def test_client_id_only_uses_default_azure_credential_managed_identity(mocker):
    mock_async_cred = mocker.AsyncMock()
    mock_sync_cred = mocker.MagicMock()
    mock_default_cred = mocker.patch.object(
        AzureBlobFileSystem,
        "_get_default_azure_credential",
        return_value=(mock_async_cred, mock_sync_cred),
    )
    mock_sp_cred = mocker.patch.object(
        AzureBlobFileSystem,
        "_get_credential_from_service_principal",
    )
    _mock_do_connect(mocker)

    uami_id = "11111111-2222-3333-4444-555555555555"
    fs = AzureBlobFileSystem(
        account_name="testaccount",
        client_id=uami_id,
        skip_instance_cache=True,
    )

    mock_sp_cred.assert_not_called()
    mock_default_cred.assert_called_once_with(managed_identity_client_id=uami_id)
    assert fs.credential is mock_async_cred
    assert fs.sync_credential is mock_sync_cred


def test_explicit_managed_identity_client_id_kwarg_preserved(mocker):
    mock_default_cred = mocker.patch.object(
        AzureBlobFileSystem,
        "_get_default_azure_credential",
        return_value=(mocker.AsyncMock(), mocker.MagicMock()),
    )
    _mock_do_connect(mocker)

    AzureBlobFileSystem(
        account_name="testaccount",
        client_id="client-id-fallback",
        managed_identity_client_id="explicit-uami-id",
        skip_instance_cache=True,
    )

    mock_default_cred.assert_called_once_with(
        managed_identity_client_id="explicit-uami-id"
    )


def test_service_principal_used_when_secret_or_tenant_provided(mocker):
    mock_async_cred = mocker.AsyncMock()
    mock_sync_cred = mocker.MagicMock()
    mock_sp_cred = mocker.patch.object(
        AzureBlobFileSystem,
        "_get_credential_from_service_principal",
        return_value=(mock_async_cred, mock_sync_cred),
    )
    mock_default_cred = mocker.patch.object(
        AzureBlobFileSystem,
        "_get_default_azure_credential",
    )
    _mock_do_connect(mocker)

    fs = AzureBlobFileSystem(
        account_name="testaccount",
        client_id="sp-client-id",
        client_secret="sp-secret",
        tenant_id="sp-tenant",
        skip_instance_cache=True,
    )

    mock_sp_cred.assert_called_once_with()
    mock_default_cred.assert_not_called()
    assert fs.credential is mock_async_cred


def test_incomplete_service_principal_still_raises(mocker):
    _mock_do_connect(mocker)

    with pytest.raises(ValueError, match="client secret"):
        AzureBlobFileSystem(
            account_name="testaccount",
            client_id="sp-client-id",
            tenant_id="sp-tenant",
            skip_instance_cache=True,
        )
