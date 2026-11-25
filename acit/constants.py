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
"""Shared constants for ACIT downloaders and ingestion pipelines."""

# Key stamped onto every row so downstream code knows the source account.
METADATA_KEY = 'downloaderMetadata'

# Standard page size for Merchant API list requests.
PAGE_SIZE = 250

# Default thread concurrency for multi-account downloads.
DEFAULT_MAX_WORKERS = 8

# Google Ads API version used for all Google Ads requests. It must be supported
# by the pinned google-ads library (see requirements_lock.txt). When changing
# it, also update the versioned google-ads imports in ads.py (ads_test checks
# that they match), tests/test_shopping.py and tools/generate_test_data.py.
ADS_API_VERSION = 'v25'
