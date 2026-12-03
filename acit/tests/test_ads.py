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
"""Tests for acit/ads.py."""

from absl.testing import absltest
from acit import ads
from acit import constants


class AdsTest(absltest.TestCase):

  def test_request_types_match_ads_api_version(self):
    # ads.py builds requests from versioned types, while the client is created
    # with constants.ADS_API_VERSION. A mismatch breaks every query.
    self.assertIn(
        f'.{constants.ADS_API_VERSION}.', ads.google_ads_service.__name__
    )


if __name__ == '__main__':
  absltest.main()
