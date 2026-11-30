#!/bin/bash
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


set -e

SCRIPT_DIR="${BASH_SOURCE%/*}"
ROOT_DIR="${SCRIPT_DIR}/../.."

# Disable the Merchant Excellence extension inside run_acit.sh so run_mex.sh
# is not executed twice when RUN_MERCHANT_EXCELLENCE=true is exported.
RUN_MERCHANT_EXCELLENCE=false "${ROOT_DIR}/acit/run_acit.sh"
"${SCRIPT_DIR}/run_mex.sh"
