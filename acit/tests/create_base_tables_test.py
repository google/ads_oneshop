# Copyright 2024 Google LLC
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

from absl.testing import absltest
from absl.testing import parameterized
from acit import create_base_tables
from acit import product
from acit.api.v0.storage import schema_pb2
import apache_beam as beam
from apache_beam import pvalue
from apache_beam.internal import pickler
from apache_beam.testing import test_pipeline
from apache_beam.testing import util


class CreateBaseTablesTest(parameterized.TestCase):

  def test_combine_campaign_settings_works(self):
    self._combine_campaign_settings_test(
        campaigns=[{
            'customer': {'id': '123'},
            'campaign': {
                'id': '123',
                'shoppingSetting': {
                    'merchantId': '456',
                },
                'advertisingChannelType': 'something',
            },
        }],
        languages=[('123', {'language': 'English', 'is_targeted': True})],
        listing_scopes=[('123', [])],
        expected=[{
            'customer_id': '123',
            'campaign_id': '123',
            'merchant_id': '456',
            'languages': [{'language': 'English', 'is_targeted': True}],
            'campaign_type': 'something',
            'enable_local': False,
            'feed_label': '',
            'inventory_filter_dimensions': [],
        }],
    )

  def test_criteria_without_campaigns_race_condition(self):
    self._combine_campaign_settings_test(
        campaigns=[],
        languages=[('123', {'language': 'English', 'is_targeted': True})],
        listing_scopes=[('123', [])],
        expected=[],
    )

  def _combine_campaign_settings_test(
      self, campaigns, languages, listing_scopes, expected
  ):
    with test_pipeline.TestPipeline() as p:
      campaign_settings = p | 'Create campaign settings' >> beam.Create(
          campaigns
      )
      languages_by_campaign_id = p | 'Create Languages' >> beam.Create(
          languages
      )
      listing_scopes_by_campaign_id = (
          p | 'Create Listing Scopes' >> beam.Create(listing_scopes)
      )

      combined = create_base_tables.combine_campaign_settings(
          campaign_settings,
          languages_by_campaign_id,
          listing_scopes_by_campaign_id,
      )

      util.assert_that(combined, util.equal_to(expected))

  def test_pipeline_with_wide_product(self):
    # Verify that the generated Proto class and its ProtoCoder are picklable
    # by reference without triggering upb Descriptor pickling errors.
    self.assertEqual(
        schema_pb2.WideProduct.__module__, 'acit.api.v0.storage.schema_pb2'
    )
    self.assertIsNotNone(pickler.dumps(schema_pb2.WideProduct))

    proto_coder = beam.coders.ProtoCoder(schema_pb2.WideProduct)
    self.assertIsNotNone(pickler.dumps(proto_coder))

    wide_prod = schema_pb2.WideProduct()
    wide_prod.account_id = '12345'
    wide_prod.offer_id = 'offer_1'
    self.assertIsNotNone(pickler.dumps(wide_prod))

    # Test running in Beam TestPipeline with ProtoCoder and proto transforms
    with test_pipeline.TestPipeline() as p:
      prods = p | 'Create Prods' >> beam.Create([wide_prod])
      approved = prods | 'Approved' >> beam.Map(product.set_product_approved)
      in_stock = (
          approved | 'In Stock' >> beam.Map(product.set_product_in_stock)
      )

      def _check(elements):
        self.assertLen(elements, 1)
        self.assertEqual(elements[0].account_id, '12345')
        self.assertEqual(elements[0].offer_id, 'offer_1')

      util.assert_that(in_stock, _check)

  def test_read_google_ads_rows_allows_missing_files(self):
    source_dir = self.create_tempdir().full_path
    with test_pipeline.TestPipeline() as p:
      rows = p | create_base_tables._read_google_ads_rows(
          'Campaign Settings', f'{source_dir}/ads/*/campaign/*.jsonlines'
      )
      util.assert_that(rows, util.equal_to([]))

  def test_read_google_ads_rows_parses_json_lines(self):
    source_dir = self.create_tempdir()
    source_dir.create_file(
        'ads/all/campaign/123-rows.jsonlines',
        content='{"campaign": {"id": "1"}}\n{"campaign": {"id": "2"}}\n',
    )
    with test_pipeline.TestPipeline() as p:
      rows = p | create_base_tables._read_google_ads_rows(
          'Campaign Settings',
          f'{source_dir.full_path}/ads/*/campaign/*.jsonlines',
      )
      util.assert_that(
          rows,
          util.equal_to([{'campaign': {'id': '1'}}, {'campaign': {'id': '2'}}]),
      )

  def test_combine_campaign_settings_ignores_shopping_setting_without_merchant_id(
      self,
  ):
    self._combine_campaign_settings_test(
        campaigns=[{
            'customer': {'id': '123'},
            'campaign': {
                'id': '999',
                'shoppingSetting': {
                    'disableProductFeed': True,
                },
                'advertisingChannelType': 'DEMAND_GEN',
            },
        }],
        languages=[],
        listing_scopes=[],
        expected=[],
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='demand_gen_with_feed_default',
          campaign_row={
              'campaign': {
                  'status': 'ENABLED',
                  'advertisingChannelType': 'DEMAND_GEN',
                  'shoppingSetting': {'merchantId': '12345'},
              }
          },
          expected=[12345],
      ),
      dict(
          testcase_name='demand_gen_with_feed_explicit_not_disabled',
          campaign_row={
              'campaign': {
                  'status': 'ENABLED',
                  'advertisingChannelType': 'DEMAND_GEN',
                  'shoppingSetting': {
                      'merchantId': '12345',
                      'disableProductFeed': False,
                  },
              }
          },
          expected=[12345],
      ),
      dict(
          testcase_name='demand_gen_with_feed_disabled',
          campaign_row={
              'campaign': {
                  'status': 'ENABLED',
                  'advertisingChannelType': 'DEMAND_GEN',
                  'shoppingSetting': {
                      'merchantId': '12345',
                      'disableProductFeed': True,
                  },
              }
          },
          expected=[],
      ),
      dict(
          testcase_name='demand_gen_without_merchant_id',
          campaign_row={
              'campaign': {
                  'status': 'ENABLED',
                  'advertisingChannelType': 'DEMAND_GEN',
                  'shoppingSetting': {'disableProductFeed': False},
              }
          },
          expected=[],
      ),
      dict(
          testcase_name='demand_gen_paused',
          campaign_row={
              'campaign': {
                  'status': 'PAUSED',
                  'advertisingChannelType': 'DEMAND_GEN',
                  'shoppingSetting': {'merchantId': '12345'},
              }
          },
          expected=[],
      ),
      dict(
          testcase_name='shopping_campaign_ignored',
          campaign_row={
              'campaign': {
                  'status': 'ENABLED',
                  'advertisingChannelType': 'SHOPPING',
                  'shoppingSetting': {'merchantId': '12345'},
              }
          },
          expected=[],
      ),
      dict(
          testcase_name='pmax_campaign_ignored',
          campaign_row={
              'campaign': {
                  'status': 'ENABLED',
                  'advertisingChannelType': 'PERFORMANCE_MAX',
                  'shoppingSetting': {'merchantId': '12345'},
              }
          },
          expected=[],
      ),
  )
  def test_extract_demand_gen_feed_merchant_ids(self, campaign_row, expected):
    self.assertEqual(
        list(create_base_tables.extract_demand_gen_feed_merchant_ids(
            campaign_row
        )),
        expected,
    )

  def test_convert_account_annotates_demand_gen_feed_via_side_input(self):
    campaigns = [
        {
            'campaign': {
                'status': 'ENABLED',
                'advertisingChannelType': 'DEMAND_GEN',
                'shoppingSetting': {'merchantId': '111'},
            }
        },
        {
            'campaign': {
                'status': 'ENABLED',
                'advertisingChannelType': 'DEMAND_GEN',
                'shoppingSetting': {
                    'merchantId': '222',
                    'disableProductFeed': True,
                },
            }
        },
    ]
    accounts = [
        {'account_id': 111, 'account_name': 'With DG Feed'},
        {'account_id': 222, 'account_name': 'DG Feed Disabled'},
        {'account_id': 333, 'account_name': 'No DG Campaign'},
    ]
    with test_pipeline.TestPipeline() as p:
      dg_ids = (
          p
          | 'Create Campaigns' >> beam.Create(campaigns)
          | 'Extract DG'
          >> beam.FlatMap(
              create_base_tables.extract_demand_gen_feed_merchant_ids
          )
          | 'Distinct DG' >> beam.Distinct()
      )
      out = (
          p
          | 'Create Accounts' >> beam.Create(accounts)
          | 'Convert Accounts'
          >> beam.Map(
              create_base_tables.convert_account,
              demand_gen_merchant_ids=pvalue.AsList(dg_ids),
          )
          | 'Pick Flag'
          >> beam.Map(
              lambda a: (int(a['account_id']), a['has_demand_gen_feed'])
          )
      )
      util.assert_that(
          out,
          util.equal_to([(111, True), (222, False), (333, False)]),
      )

  def test_convert_account_with_empty_campaigns_sets_false(self):
    accounts = [{'account_id': 111, 'account_name': 'Standalone'}]
    with test_pipeline.TestPipeline() as p:
      dg_ids = (
          p
          | 'Empty Campaigns' >> beam.Create([])
          | 'Extract DG'
          >> beam.FlatMap(
              create_base_tables.extract_demand_gen_feed_merchant_ids
          )
          | 'Distinct DG' >> beam.Distinct()
      )
      out = (
          p
          | 'Create Accounts' >> beam.Create(accounts)
          | 'Convert Accounts'
          >> beam.Map(
              create_base_tables.convert_account,
              demand_gen_merchant_ids=pvalue.AsList(dg_ids),
          )
          | 'Pick Flag'
          >> beam.Map(
              lambda a: (int(a['account_id']), a['has_demand_gen_feed'])
          )
      )
      util.assert_that(out, util.equal_to([(111, False)]))

  def test_split_v1_product_reconstructs_composite_offer_id(self):
    """Verifies split_v1_product builds the composite offer_id key."""
    raw_product = {
        'offer_id': 'sku123',
        'content_language': 'en',
        'feed_label': 'US',
        'legacy_local': False,
        'product_status': {
            'destination_statuses': [{
                'reporting_context': 'SHOPPING_ADS',
                'approved_countries': ['US'],
            }],
        },
        create_base_tables.METADATA_KEY: {'accountId': '12345'},
    }

    wide = create_base_tables.split_v1_product(raw_product)

    self.assertIn('product_status', raw_product)
    self.assertEqual(wide.account_id, '12345')
    self.assertEqual(wide.channel, 'online')
    self.assertEqual(wide.offer_id, 'online:en:US:sku123')
    self.assertEqual(wide.product.offer_id, 'sku123')
    self.assertEqual(wide.product.content_language, 'en')
    self.assertEqual(wide.product.feed_label, 'US')
    self.assertEqual(
        list(wide.status.destination_statuses[0].approved_countries), ['US']
    )

    local_wide = create_base_tables.split_v1_product(
        {**raw_product, 'legacy_local': True, 'content_language': 'fr'}
    )
    self.assertEqual(local_wide.offer_id, 'local:fr:US:sku123')
    self.assertEqual(local_wide.product.offer_id, 'sku123')


if __name__ == '__main__':
  absltest.main()
