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
"""Unit tests for the Merchant API v1 reports downloader."""

import json
from unittest import mock

from absl.testing import absltest
from absl.testing import parameterized
from acit import merchant_reports
from etils import epath
from google.api_core import exceptions as gax_exceptions
from google.shopping import merchant_reports_v1 as mr


class MerchantReportsTest(parameterized.TestCase):
  """Tests for Merchant API v1 reports ingestion."""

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
  def test_market_insights_propagates_unexpected_exception_without_fallback(
      self, error
  ):
    """Propagates unexpected Market Insights errors without a fallback file."""
    client = mock.MagicMock()
    client.search.side_effect = error
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(mr, 'ReportServiceClient', return_value=client):
      with self.assertRaises(type(error)):
        merchant_reports.download_reports(None, ['123'], mc_path)

    self.assertFalse((mc_path / '123' / 'reports' / 'rows.jsonlines').exists())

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
  def test_product_view_propagates_unexpected_exception_without_fallback(
      self, error
  ):
    """Propagates unexpected product_view errors without a fallback file."""
    def fake_search(request):
      if 'price_competitiveness_product_view' in request.query:
        return []
      raise error

    client = mock.MagicMock()
    client.search.side_effect = fake_search
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(mr, 'ReportServiceClient', return_value=client):
      with self.assertRaises(type(error)):
        merchant_reports.download_reports(None, ['123'], mc_path)

    self.assertFalse((mc_path / '123' / 'reports' / 'rows.jsonlines').exists())

  def test_product_view_propagates_mid_stream_exception_and_cleans_up_file(
      self,
  ):
    """Propagates mid-stream errors and removes the partial output file."""
    def failing_pager():
      yield mr.ReportRow(
          product_view=mr.ProductView(id='online:en:US:SKU1', offer_id='SKU1')
      )
      raise gax_exceptions.ServiceUnavailable('mid-stream failure')

    def fake_search(request):
      if 'price_competitiveness_product_view' in request.query:
        return []
      return failing_pager()

    client = mock.MagicMock()
    client.search.side_effect = fake_search
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(mr, 'ReportServiceClient', return_value=client):
      with self.assertRaises(gax_exceptions.ServiceUnavailable):
        merchant_reports.download_reports(None, ['123'], mc_path)

    self.assertFalse((mc_path / '123' / 'reports' / 'rows.jsonlines').exists())

  @parameterized.named_parameters(
      ('permission_denied', gax_exceptions.PermissionDenied('no permission')),
      (
          'failed_precondition',
          gax_exceptions.FailedPrecondition(
              'Market Insights is not enabled for account 123.'
          ),
      ),
      ('not_found', gax_exceptions.NotFound('not found')),
  )
  def test_market_insights_tolerates_expected_non_fatal_errors(self, error):
    """Treats expected non-fatal Market Insights errors as disabled."""
    def fake_search(request):
      if 'price_competitiveness_product_view' in request.query:
        raise error
      return []

    client = mock.MagicMock()
    client.search.side_effect = fake_search
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(mr, 'ReportServiceClient', return_value=client):
      merchant_reports.download_reports(None, ['123'], mc_path)

    row = json.loads(
        (mc_path / '123' / 'reports' / 'rows.jsonlines').read_text().strip()
    )
    self.assertEqual(int(row['account_id']), 123)
    self.assertFalse(row['has_market_insights'])
    self.assertEqual(row['structured_data_issues'], [])
    self.assertEqual(row['downloaderMetadata'], {'accountId': '123'})

  @parameterized.named_parameters(
      ('permission_denied', gax_exceptions.PermissionDenied('no permission')),
      ('not_found', gax_exceptions.NotFound('not found')),
  )
  def test_product_view_tolerates_expected_non_fatal_errors(self, error):
    """Treats PermissionDenied and NotFound on product_view as empty."""
    def fake_search(request):
      if 'price_competitiveness_product_view' in request.query:
        return [
            mr.ReportRow(
                price_competitiveness_product_view=(
                    mr.PriceCompetitivenessProductView(
                        id='online:en:US:SKU1', report_country_code='US'
                    )
                )
            )
        ]
      raise error

    client = mock.MagicMock()
    client.search.side_effect = fake_search
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(mr, 'ReportServiceClient', return_value=client):
      merchant_reports.download_reports(None, ['123'], mc_path)

    row = json.loads(
        (mc_path / '123' / 'reports' / 'rows.jsonlines').read_text().strip()
    )
    self.assertEqual(int(row['account_id']), 123)
    self.assertTrue(row['has_market_insights'])
    self.assertEqual(row['structured_data_issues'], [])

  def test_writes_market_insights_and_structured_data_issues(self):
    """Serializes Market Insights flag and structured data issues."""
    def fake_search(request):
      if 'price_competitiveness_product_view' in request.query:
        return [
            mr.ReportRow(
                price_competitiveness_product_view=(
                    mr.PriceCompetitivenessProductView(
                        id='online:en:US:SKU1', report_country_code='US'
                    )
                )
            )
        ]
      return [
          mr.ReportRow(
              product_view=mr.ProductView(
                  id='online:en:US:SKU1', offer_id='SKU1'
              )
          )
      ]

    client = mock.MagicMock()
    client.search.side_effect = fake_search
    mc_path = epath.Path(self.create_tempdir().full_path)

    with mock.patch.object(mr, 'ReportServiceClient', return_value=client):
      merchant_reports.download_reports(None, ['123'], mc_path)

    lines = (
        (mc_path / '123' / 'reports' / 'rows.jsonlines')
        .read_text()
        .splitlines()
    )
    self.assertLen(lines, 1)
    row = json.loads(lines[0])
    self.assertEqual(int(row['account_id']), 123)
    self.assertTrue(row['has_market_insights'])
    self.assertLen(row['structured_data_issues'], 1)
    self.assertEqual(row['structured_data_issues'][0]['offer_id'], 'SKU1')
    self.assertEqual(row['downloaderMetadata'], {'accountId': '123'})


if __name__ == '__main__':
  absltest.main()
