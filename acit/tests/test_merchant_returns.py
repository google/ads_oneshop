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
"""Unit tests for the Merchant API v1 online return policies downloader."""

import json
from unittest import mock

from absl.testing import absltest
from absl.testing import parameterized
from acit import merchant_returns
from etils import epath
from google.api_core import exceptions as gax_exceptions
from google.shopping import merchant_accounts_v1 as ma


class MerchantReturnsTest(parameterized.TestCase):
  """Tests for Merchant API v1 return policies ingestion."""

  @parameterized.named_parameters(
      (
          'service_unavailable',
          gax_exceptions.ServiceUnavailable('backend down'),
      ),
      (
          'resource_exhausted',
          gax_exceptions.ResourceExhausted('quota exceeded'),
      ),
      ('unauthenticated', gax_exceptions.Unauthenticated('bad token')),
      ('runtime_error', RuntimeError('unexpected failure')),
  )
  def test_propagates_unexpected_exception_without_fallback(self, error):
    """Propagates unexpected API/runtime errors without a fallback file."""
    client = mock.MagicMock()
    client.list_online_return_policies.side_effect = error
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(
        ma, 'OnlineReturnPolicyServiceClient', return_value=client
    ):
      with self.assertRaises(type(error)):
        merchant_returns.download_returns(None, ['123'], mc_path)

    self.assertFalse((mc_path / '123' / 'returns' / 'rows.jsonlines').exists())

  def test_propagates_exception_when_one_of_multiple_accounts_fails(self):
    """Fails the run if any worker fails in a multi-account download."""
    def fake_list(request):
      if request.parent == 'accounts/200':
        raise gax_exceptions.ServiceUnavailable('transient error')
      return [
          ma.OnlineReturnPolicy(
              name='accounts/100/onlineReturnPolicies/policy-1'
          )
      ]

    client = mock.MagicMock()
    client.list_online_return_policies.side_effect = fake_list
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(
        ma, 'OnlineReturnPolicyServiceClient', return_value=client
    ):
      with self.assertRaises(gax_exceptions.ServiceUnavailable):
        merchant_returns.download_returns(
            None, ['100', '200'], mc_path, max_workers=2
        )

  def test_all_permission_denied_writes_single_empty_fallback(self):
    """Writes one empty fallback row when every account is PermissionDenied."""
    client = mock.MagicMock()
    client.list_online_return_policies.side_effect = (
        gax_exceptions.PermissionDenied('forbidden')
    )
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(
        ma, 'OnlineReturnPolicyServiceClient', return_value=client
    ):
      merchant_returns.download_returns(None, ['100', '200'], mc_path)

    fallback = mc_path / '100' / 'returns' / 'rows.jsonlines'
    self.assertTrue(fallback.exists())
    self.assertFalse((mc_path / '200' / 'returns' / 'rows.jsonlines').exists())
    row = json.loads(fallback.read_text().strip())
    self.assertEqual(int(row['account_id']), 100)
    self.assertEqual(row['returns'], [])
    self.assertEqual(row['downloaderMetadata'], {'accountId': '100'})

  def test_permission_denied_and_empty_account_does_not_fabricate_skipped_row(
      self,
  ):
    """Does not write a placeholder row for a skipped account if files exist."""
    def fake_list(request):
      if request.parent == 'accounts/100':
        raise gax_exceptions.PermissionDenied('forbidden')
      return []

    client = mock.MagicMock()
    client.list_online_return_policies.side_effect = fake_list
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(
        ma, 'OnlineReturnPolicyServiceClient', return_value=client
    ):
      merchant_returns.download_returns(None, ['100', '200'], mc_path)

    self.assertFalse((mc_path / '100' / 'returns' / 'rows.jsonlines').exists())
    row = json.loads(
        (mc_path / '200' / 'returns' / 'rows.jsonlines').read_text().strip()
    )
    self.assertEqual(int(row['account_id']), 200)
    self.assertEqual(row['returns'], [])

  def test_not_found_writes_empty_returns_record(self):
    """Treats NotFound as an empty return policy list for that account."""
    client = mock.MagicMock()
    client.list_online_return_policies.side_effect = gax_exceptions.NotFound(
        'not found'
    )
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(
        ma, 'OnlineReturnPolicyServiceClient', return_value=client
    ):
      merchant_returns.download_returns(None, ['123'], mc_path)

    row = json.loads(
        (mc_path / '123' / 'returns' / 'rows.jsonlines').read_text().strip()
    )
    self.assertEqual(int(row['account_id']), 123)
    self.assertEqual(row['returns'], [])

  def test_writes_return_policies_for_account(self):
    """Serializes return policies and downloader metadata to JSON lines."""
    client = mock.MagicMock()
    client.list_online_return_policies.return_value = [
        ma.OnlineReturnPolicy(name='accounts/123/onlineReturnPolicies/policy-1')
    ]
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(
        ma, 'OnlineReturnPolicyServiceClient', return_value=client
    ):
      merchant_returns.download_returns(None, ['123'], mc_path)

    row = json.loads(
        (mc_path / '123' / 'returns' / 'rows.jsonlines').read_text().strip()
    )
    self.assertEqual(int(row['account_id']), 123)
    self.assertLen(row['returns'], 1)
    self.assertEqual(
        row['returns'][0]['name'],
        'accounts/123/onlineReturnPolicies/policy-1',
    )
    self.assertEqual(row['downloaderMetadata'], {'accountId': '123'})


if __name__ == '__main__':
  absltest.main()
