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

# pylint: mode=test

import os
from unittest import mock

from absl.testing import absltest
from absl.testing import flagsaver
from absl.testing import parameterized
from acit import acit
from acit import gaql
from google import auth
from google.ads.googleads import client
from google.auth import credentials

_ADWORDS_SCOPE = 'https://www.googleapis.com/auth/adwords'
_CONTENT_SCOPE = 'https://www.googleapis.com/auth/content'


class TestAcit(parameterized.TestCase):

  def setUp(self):
    super().setUp()
    self._old_environ = os.environ.copy()
    self._logging_cm = self.enter_context(self.assertLogs())
    # Never look up real Application Default Credentials, so tests behave the
    # same on any machine.
    self._mock_auth_default = self.enter_context(
        mock.patch.object(
            auth,
            'default',
            autospec=True,
            return_value=(
                mock.create_autospec(credentials.Credentials, instance=True),
                'test-project',
            ),
        )
    )

    # Merchant Center data is pulled via the Merchant API (stable v1) gRPC
    # clients. Stub those out so the tests exercise only the credential / Ads
    # logic without making real network calls. `download_accounts` returns the
    # (aggregators, standalones, leaf->parent) topology;
    # the rest are side-effect only.
    self._mc_downloaders = [
        self.enter_context(
            mock.patch.object(
                acit.merchant_accounts,
                'download_accounts',
                autospec=True,
                return_value=(set(), set(), {}),
            )
        )
    ]
    for module, function_name in (
        (acit.merchant_products, 'download_products'),
        (acit.merchant_lia, 'download_omnichannel_settings'),
        (acit.merchant_shipping, 'download_shipping_settings'),
        (acit.merchant_programs, 'download_programs'),
        (acit.merchant_returns, 'download_returns'),
        (acit.merchant_promotions, 'download_promotions'),
        (acit.merchant_reports, 'download_reports'),
    ):
      self._mc_downloaders.append(
          self.enter_context(
              mock.patch.object(module, function_name, autospec=True)
          )
      )

  def tearDown(self):
    super().tearDown()
    for k in self._old_environ:
      os.environ[k] = self._old_environ[k]

  @mock.patch.object(gaql, 'run_query', autospec=True)
  def test_login_customer_id(self, run_query):
    ads_client = mock.create_autospec(client.GoogleAdsClient, instance=True)
    with mock.patch.object(
        client, 'GoogleAdsClient', return_value=ads_client, autospec=True
    ):
      run_query.return_value = []

      output_dir = self.create_tempdir()
      with flagsaver.as_parsed(
          customer_id=['123'],
          output=str(output_dir),
      ):
        acit.main(None)
        self.assertEqual('123', ads_client.login_customer_id)
        self.assertEqual('123', run_query.call_args.kwargs['customer_id'])

  @mock.patch.object(gaql, 'run_query', autospec=True)
  def test_login_customer_id_with_subaccount(self, run_query):
    ads_client = mock.create_autospec(client.GoogleAdsClient, instance=True)
    with mock.patch.object(
        client, 'GoogleAdsClient', return_value=ads_client, autospec=True
    ):
      run_query.return_value = []

      output_dir = self.create_tempdir()
      with flagsaver.as_parsed(
          customer_id=['456:789'],
          output=str(output_dir),
      ):
        acit.main(None)
        self.assertEqual('456', ads_client.login_customer_id)
        self.assertEqual('789', run_query.call_args.kwargs['customer_id'])

  @parameterized.named_parameters(
      {
          'testcase_name': 'use_oauth',
          'client_id': 'abc',
          'client_secret': '123',
          'refresh_token': '!@#',
          'expect_is_adc': False,
      },
      {
          'testcase_name': 'no_client_id',
          'client_id': '',
          'client_secret': '123',
          'refresh_token': '!@#',
          'expect_is_adc': True,
      },
      {
          'testcase_name': 'no_client_secret',
          'client_id': 'abc',
          'client_secret': '',
          'refresh_token': '!@#',
          'expect_is_adc': True,
      },
      {
          'testcase_name': 'no_refresh_token',
          'client_id': 'abc',
          'client_secret': '123',
          'refresh_token': '',
          'expect_is_adc': True,
      },
  )
  @mock.patch.object(gaql, 'run_query', autospec=True)
  def test_credentials(
      self,
      run_query,
      client_id,
      client_secret,
      refresh_token,
      expect_is_adc,
  ):
    os.environ['GOOGLE_ADS_CLIENT_ID'] = client_id
    os.environ['GOOGLE_ADS_CLIENT_SECRET'] = client_secret
    os.environ['GOOGLE_ADS_REFRESH_TOKEN'] = refresh_token

    ads_client = mock.create_autospec(client.GoogleAdsClient, instance=True)
    with mock.patch.object(
        client, 'GoogleAdsClient', return_value=ads_client, autospec=True
    ):
      run_query.return_value = []

      output_dir = self.create_tempdir()
      with flagsaver.as_parsed(
          output=str(output_dir),
      ):
        acit.main(None)
        if expect_is_adc:
          self._mock_auth_default.assert_called()
          self.assertTrue(
              any([
                  'application default' in output
                  for output in self._logging_cm.output
              ]),
              'use of application default credentials not logged',
          )
        else:
          self._mock_auth_default.assert_not_called()
          self.assertTrue(
              any(['oauth' in output for output in self._logging_cm.output]),
              'use of oauth credentials not logged',
          )

  @mock.patch.object(gaql, 'run_query', autospec=True)
  def test_adc_requests_explicit_scopes_per_api(self, unused_run_query):
    # Cloud Run / Compute Engine credentials ignore client library default
    # scopes under google-auth >= 2.48, so ADC must request scopes explicitly.
    self.enter_context(
        mock.patch.dict(
            os.environ,
            {
                'GOOGLE_ADS_CLIENT_ID': '',
                'GOOGLE_ADS_CLIENT_SECRET': '',
                'GOOGLE_ADS_REFRESH_TOKEN': '',
            },
        )
    )
    ads_creds = mock.create_autospec(credentials.Credentials, instance=True)
    mc_creds = mock.create_autospec(credentials.Credentials, instance=True)
    unscoped_creds = mock.create_autospec(
        credentials.Credentials, instance=True
    )
    creds_by_scopes = {
        (_ADWORDS_SCOPE,): ads_creds,
        (_CONTENT_SCOPE,): mc_creds,
    }

    def fake_default(scopes=None, **unused_kwargs):
      return creds_by_scopes.get(tuple(scopes or ()), unscoped_creds), 'proj'

    self._mock_auth_default.side_effect = fake_default
    ads_client = mock.create_autospec(client.GoogleAdsClient, instance=True)
    with mock.patch.object(
        client, 'GoogleAdsClient', return_value=ads_client, autospec=True
    ) as mock_ads_client_class:
      with flagsaver.as_parsed(
          customer_id=['123'],
          output=str(self.create_tempdir()),
      ):
        acit.main(None)

    self._mock_auth_default.assert_any_call(scopes=[_ADWORDS_SCOPE])
    self._mock_auth_default.assert_any_call(scopes=[_CONTENT_SCOPE])
    self.assertEqual(2, self._mock_auth_default.call_count)
    self.assertIs(
        ads_creds, mock_ads_client_class.call_args.kwargs['credentials']
    )
    for downloader in self._mc_downloaders:
      downloader.assert_called_once()
      self.assertIs(mc_creds, downloader.call_args.args[0], downloader)


class TestAcitQueries(absltest.TestCase):

  def test_campaign_settings_gaql_includes_demand_gen_feed_flag(self):
    self.assertIn(
        'campaign.shopping_setting.disable_product_feed',
        acit._GAQL_CAMPAIGN_SETTINGS,
    )
    self.assertIn(
        'campaign.shopping_setting.merchant_id',
        acit._GAQL_CAMPAIGN_SETTINGS,
    )
    self.assertIn(
        'campaign.advertising_channel_type',
        acit._GAQL_CAMPAIGN_SETTINGS,
    )


if __name__ == '__main__':
  absltest.main()
