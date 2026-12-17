# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Utility script to register a GCP project with a Merchant Center account.

This corresponds to the one-time developer registration setup via the
`registerGcp` call of the DeveloperRegistrationService in the Merchant API.
"""

from collections.abc import Sequence
import os

from absl import app
from absl import flags
from absl import logging
from acit.auth import oauth
from etils import epath
from google import auth
from google.api_core import exceptions as gax_exceptions
from google.auth import credentials
from google.auth import impersonated_credentials
from google.oauth2 import credentials as oauth_credentials
from google.shopping import merchant_accounts_v1


_OAUTH_TOKEN_ENDPOINT = 'https://oauth2.googleapis.com/token'
_CONTENT_SCOPE = 'https://www.googleapis.com/auth/content'
_CLOUD_PLATFORM_SCOPE = 'https://www.googleapis.com/auth/cloud-platform'
_USER_MANAGED_SA_SUFFIX = '.iam.gserviceaccount.com'
_DISALLOWED_DEVELOPER_EMAIL_SUFFIXES = (
    '.gserviceaccount.com',
    '.googleusercontent.com',
)

_ACCOUNT_ID = flags.DEFINE_string(
    'account_id',
    None,
    'The Merchant Center account ID.',
)

_DEVELOPER_EMAIL = flags.DEFINE_string(
    'developer_email',
    None,
    (
        'Optional Merchant Center admin developer email for API notifications.'
        ' Must be a Google Account email (not a service account); omit when'
        ' registering with a service account.'
    ),
)

_IMPERSONATE_SERVICE_ACCOUNT = flags.DEFINE_string(
    'impersonate_service_account',
    None,
    (
        'Optional service account email to impersonate via IAM Credentials API'
        ' when calling registerGcp (mints a content-scoped token).'
    ),
)

_QUOTA_PROJECT = flags.DEFINE_string(
    'quota_project',
    None,
    (
        'Optional GCP project ID used as the quota project'
        ' (X-Goog-User-Project) for the IAM Credentials API call when'
        ' --impersonate_service_account is set. Defaults to the project'
        ' inferred from the service account email, then the ADC quota project,'
        ' GOOGLE_CLOUD_PROJECT, or ADC default project.'
    ),
)

_CLIENT_SECRETS_PATH = epath.DEFINE_path(
    'client_secrets_path',
    'client_secrets.json',
    'The path to the client secrets file.',
)

_REFRESH_TOKEN_PATH = epath.DEFINE_path(
    'refresh_token_path',
    'refresh_token.txt',
    'The path to the OAuth refresh token file.',
)


def _infer_project_from_service_account(sa_email: str) -> str | None:
  """Extracts the GCP project ID from a user-managed service account email."""
  if '@' not in sa_email:
    return None
  domain = sa_email.split('@', 1)[1].lower()
  if not domain.endswith(_USER_MANAGED_SA_SUFFIX):
    return None
  project_id = domain[: -len(_USER_MANAGED_SA_SUFFIX)]
  return project_id or None


def get_credentials(
    client_secrets_path: epath.Path,
    refresh_token_path: epath.Path,
    impersonate_service_account: str | None = None,
    quota_project: str | None = None,
) -> credentials.Credentials:
  """Get credentials via SA impersonation, env vars, local OAuth files, or ADC."""
  if impersonate_service_account:
    logging.info(
        'Impersonating service account %s with scope %s.',
        impersonate_service_account,
        _CONTENT_SCOPE,
    )
    source_creds, default_project = auth.default(
        scopes=[_CLOUD_PLATFORM_SCOPE]
    )
    assert isinstance(source_creds, credentials.Credentials)
    resolved_quota_project = (
        quota_project
        or _infer_project_from_service_account(impersonate_service_account)
        or getattr(source_creds, 'quota_project_id', None)
        or os.environ.get('GOOGLE_CLOUD_PROJECT', '').strip()
        or default_project
    )
    if resolved_quota_project and hasattr(source_creds, 'with_quota_project'):
      source_creds = source_creds.with_quota_project(resolved_quota_project)
    return impersonated_credentials.Credentials(
        source_credentials=source_creds,
        target_principal=impersonate_service_account,
        target_scopes=[_CONTENT_SCOPE],
    )

  access_token = os.environ.get('GOOGLE_ADS_ACCESS_TOKEN', '').strip()
  if access_token:
    logging.info('Using raw access token from environment.')
    return oauth_credentials.Credentials(token=access_token)

  refresh_token = os.environ.get('GOOGLE_ADS_REFRESH_TOKEN', '').strip()
  client_id = os.environ.get('GOOGLE_ADS_CLIENT_ID', '').strip()
  client_secret = os.environ.get('GOOGLE_ADS_CLIENT_SECRET', '').strip()

  if not (refresh_token and client_id and client_secret):
    # Try to load from local files if they exist
    if client_secrets_path.exists() and refresh_token_path.exists():
      logging.info('Loading OAuth credentials from local files.')
      try:
        secrets = oauth.get_secrets_dict(str(client_secrets_path))
        client_id, client_secret = oauth.get_client_id_and_secret(secrets)
        refresh_token = refresh_token_path.read_text().strip()
      except Exception as e:  # pylint: disable=broad-exception-caught
        logging.warning('Failed to load OAuth credentials from files: %s', e)

  if refresh_token and client_id and client_secret:
    logging.info('Using OAuth credentials for registration.')
    return oauth_credentials.Credentials(
        token=None,
        refresh_token=refresh_token,
        token_uri=_OAUTH_TOKEN_ENDPOINT,
        client_id=client_id,
        client_secret=client_secret,
    )

  logging.info(
      'Falling back to Application Default Credentials with scope %s.',
      _CONTENT_SCOPE,
  )
  creds, _ = auth.default(scopes=[_CONTENT_SCOPE])
  assert isinstance(creds, credentials.Credentials)
  return creds


def register_gcp_project(
    account_id: str,
    developer_email: str | None,
    creds: credentials.Credentials,
) -> None:
  """Registers the Google Cloud project with the Merchant Center account."""
  if developer_email:
    logging.info(
        'Registering GCP project with Merchant Center ID %s for developer %s',
        account_id,
        developer_email,
    )
  else:
    logging.info(
        'Registering GCP project with Merchant Center ID %s (no developer'
        ' email)',
        account_id,
    )
  client = merchant_accounts_v1.DeveloperRegistrationServiceClient(
      credentials=creds)
  request_kwargs = {'name': f'accounts/{account_id}/developerRegistration'}
  if developer_email:
    request_kwargs['developer_email'] = developer_email
  request = merchant_accounts_v1.RegisterGcpRequest(**request_kwargs)
  try:
    response = client.register_gcp(request=request)
    logging.info('Successfully registered GCP project. Response: %s', response)
    print(f'Registration successful! Response Details:\n{response}')
  except gax_exceptions.AlreadyExists:
    logging.info('GCP project already registered. Fetching details...')
    try:
      existing = client.get_account_for_gcp_registration(request={})
      print(f'GCP project is already registered to: {existing.name}')
      logging.info('Existing registration: %s', existing)
    except Exception as e:
      logging.error('Could not fetch existing registration details: %s', e)
      raise


def main(argv: Sequence[str]) -> None:
  if len(argv) > 1:
    raise app.UsageError('Too many command-line arguments.')

  if not _ACCOUNT_ID.value:
    raise app.UsageError('--account_id is required.')

  developer_email = (_DEVELOPER_EMAIL.value or '').strip() or None
  if developer_email and developer_email.lower().endswith(
      _DISALLOWED_DEVELOPER_EMAIL_SUFFIXES
  ):
    raise app.UsageError(
        '--developer_email must be a Google Account email, not a service'
        ' account. Omit --developer_email when registering with a service'
        ' account.'
    )

  impersonate_sa = (
      (_IMPERSONATE_SERVICE_ACCOUNT.value or '').strip() or None
  )
  quota_project = (_QUOTA_PROJECT.value or '').strip() or None

  creds = get_credentials(
      client_secrets_path=_CLIENT_SECRETS_PATH.value,
      refresh_token_path=_REFRESH_TOKEN_PATH.value,
      impersonate_service_account=impersonate_sa,
      quota_project=quota_project,
  )

  try:
    register_gcp_project(
        account_id=_ACCOUNT_ID.value,
        developer_email=developer_email,
        creds=creds,
    )
  except Exception as e:
    logging.error('Error during GCP registration: %s', e)
    raise e


if __name__ == '__main__':
  app.run(main)
