-- Copyright 2024 Google LLC
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Outputs the fixed 60% (0.6) overall Merchant Excellence benchmark target
-- for both LIA and non-LIA filter rows. Keeping both rows equal guarantees
-- that Looker Studio's AVG(benchmark_score) stays at 0.6 whether only
-- non-LIA metrics or both lia_settings options are selected.
CREATE OR REPLACE TABLE ${PROJECT_NAME}.${DATASET_NAME}.MEX_benchmark_scores
AS (
  SELECT *
  FROM UNNEST(
    ARRAY<STRUCT<
      lia_metric BOOL,
      lia_settings STRING,
      benchmark_score FLOAT64>>[
      (TRUE, 'Uncheck this one to remove LIA metrics', 0.6),
      (FALSE, 'Check both to include LIA metrics', 0.6)])
);
