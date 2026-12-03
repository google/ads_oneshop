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
"""Tests for error handling in acit/gaql.py."""

from concurrent import futures
import multiprocessing as mp
import os
import threading
import types
from unittest import mock

from absl.testing import absltest
from acit import gaql
from google.ads.googleads import client
from google.ads.googleads import errors


def _child_row(customer_id: int) -> types.SimpleNamespace:
  return types.SimpleNamespace(
      customer_client=types.SimpleNamespace(id=customer_id)
  )


class _UnpicklableError(Exception):
  """Like GoogleAdsException, which holds gRPC objects that can't be pickled."""

  def __init__(self):
    super().__init__(threading.RLock())


def _query_to_file_with_unpicklable_error(output_dir: str) -> None:
  """Fails a query in a spawned worker, where the test's mocks don't apply."""
  with mock.patch.object(gaql.ads, 'query', side_effect=_UnpicklableError()):
    gaql.query_to_file(
        customer_id='1',
        query='SELECT campaign.id FROM campaign',
        ads_client=mock.create_autospec(client.GoogleAdsClient, instance=True),
        output_dir=output_dir,
        use_simple_filename=True,
    )


class RunQueryTest(absltest.TestCase):
  """Tests for error handling in gaql.run_query."""

  def setUp(self):
    super().setUp()
    self._ads_client = mock.create_autospec(
        client.GoogleAdsClient, instance=True
    )
    self._output_dir = self.create_tempdir().full_path
    # Mocks don't reach spawned worker processes, so query leaves on threads.
    self.enter_context(
        mock.patch.object(
            gaql.futures,
            'ProcessPoolExecutor',
            lambda mp_context: futures.ThreadPoolExecutor(max_workers=2),
        )
    )

  def _run_query(self):
    gaql.run_query(
        query='SELECT campaign.id FROM campaign',
        ads_client=self._ads_client,
        customer_id='123',
        output_dir=self._output_dir,
        use_simple_filename=True,
    )

  def _patch_ads_query(self, failing_ids):
    def fake_query(customer_id, query, ads_client):
      del ads_client  # Unused.
      if 'FROM customer_client' in query:
        return iter([_child_row(1), _child_row(2)])
      if customer_id in failing_ids:
        raise _UnpicklableError()
      return iter([])

    return mock.patch.object(gaql.ads, 'query', side_effect=fake_query)

  def test_account_hierarchy_failure_is_raised(self):
    with mock.patch.object(
        gaql.ads, 'query', side_effect=RuntimeError('UNSUPPORTED_VERSION')
    ):
      with self.assertRaisesRegex(RuntimeError, 'UNSUPPORTED_VERSION'):
        self._run_query()

  def test_all_accounts_failing_is_raised(self):
    with self._patch_ads_query(failing_ids={'1', '2'}):
      with self.assertRaisesRegex(gaql.AdsQueryError, 'all 2 accounts'):
        self._run_query()

  def test_some_accounts_failing_is_tolerated(self):
    with self._patch_ads_query(failing_ids={'2'}):
      self._run_query()
    self.assertTrue(
        os.path.exists(os.path.join(self._output_dir, '1-rows.jsonlines'))
    )


class QueryToFileTest(absltest.TestCase):
  """Tests for error handling in gaql.query_to_file."""

  def _query_to_file(self):
    gaql.query_to_file(
        customer_id='1',
        query='SELECT campaign.id FROM campaign',
        ads_client=mock.create_autospec(client.GoogleAdsClient, instance=True),
        output_dir=self.create_tempdir().full_path,
        use_simple_filename=True,
    )

  def test_errors_reach_parent_process(self):
    """Errors raised in a spawned worker, as in run_query, reach the parent."""
    with futures.ProcessPoolExecutor(
        max_workers=1, mp_context=mp.get_context('spawn')
    ) as executor:
      future = executor.submit(
          _query_to_file_with_unpicklable_error,
          self.create_tempdir().full_path,
      )
      with self.assertRaisesRegex(gaql.AdsQueryError, '_UnpicklableError'):
        future.result()

  def test_google_ads_errors_are_summarized(self):
    """AdsQueryError keeps the request ID, error codes and messages."""
    failure = types.SimpleNamespace(
        errors=[
            types.SimpleNamespace(
                error_code='request_error: UNSUPPORTED_VERSION\n',
                message='Version v22 is deprecated.',
            )
        ]
    )
    error = errors.GoogleAdsException(
        error=None, call=None, failure=failure, request_id='abc123'
    )
    with mock.patch.object(gaql.ads, 'query', side_effect=error):
      with self.assertRaisesRegex(
          gaql.AdsQueryError,
          'abc123.*UNSUPPORTED_VERSION.*Version v22 is deprecated',
      ):
        self._query_to_file()


if __name__ == '__main__':
  absltest.main()
