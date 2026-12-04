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
"""Verifies 1:1 parity between MEX benchmark CSVs and all_metrics.sql."""

import csv
import pathlib
import re

from absl.testing import absltest

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
_BENCHMARK_VALUES_CSV = _REPO_ROOT / 'benchmark' / 'benchmark_values.csv'
_BENCHMARK_DETAILS_CSV = _REPO_ROOT / 'benchmark' / 'benchmark_details.csv'
_ALL_METRICS_SQL = (
    _REPO_ROOT / 'extensions' / 'merchant_excellence' / 'all_metrics.sql'
)

_VALID_COMPARISON_TYPES = frozenset({'GREATER THAN', 'LESS THAN'})
_VALID_METRIC_LEVELS = frozenset({'account', 'offer'})
_VALID_PRIORITIES = frozenset({'High', 'Medium', 'Low', 'High/Low'})
_VALID_BOOL_STRINGS = frozenset({'TRUE', 'FALSE'})


def _read_csv_rows(path: pathlib.Path) -> list[dict[str, str]]:
  with path.open(newline='', encoding='utf-8') as f:
    return list(csv.DictReader(f))


def _extract_all_metrics_sql_names(sql_text: str) -> list[str]:
  """Extracts metric_name literals from every CTE unioned in AllMetrics."""
  all_metrics_match = re.search(
      r'\bAllMetrics\s+AS\s*\((.*?)\)\s*,',
      sql_text,
      flags=re.DOTALL,
  )
  if not all_metrics_match:
    raise AssertionError('Could not find AllMetrics CTE in all_metrics.sql')

  unioned_ctes = re.findall(
      r'SELECT\s+\*\s+FROM\s+(\w+)',
      all_metrics_match.group(1),
  )
  if not unioned_ctes:
    raise AssertionError('AllMetrics CTE has no SELECT * FROM <CTE> entries')

  # Extract the body of each top-level CTE in the MEX_All_Metrics query.
  cte_bodies: dict[str, str] = {}
  mex_section = sql_text[sql_text.index('MEX_All_Metrics\n'):]
  cte_headers = list(re.finditer(r'(?m)^  (\w+)\s+AS\s*\(', mex_section))
  for idx, match in enumerate(cte_headers):
    name = match.group(1)
    start = match.end()
    end = (
        cte_headers[idx + 1].start()
        if idx + 1 < len(cte_headers)
        else len(mex_section)
    )
    cte_bodies[name] = mex_section[start:end]

  metric_names: list[str] = []
  for cte_name in unioned_ctes:
    if cte_name not in cte_bodies:
      raise AssertionError(
          f'CTE {cte_name!r} referenced in AllMetrics not found in'
          ' MEX_All_Metrics'
      )
    matches = re.findall(
        r"'([^']+)'\s+AS\s+metric_name",
        cte_bodies[cte_name],
    )
    if len(matches) != 1:
      raise AssertionError(
          f'Expected exactly 1 metric_name literal in CTE {cte_name!r},'
          f' found {matches!r}'
      )
    metric_names.append(matches[0])

  return metric_names


class BenchmarkParityTest(absltest.TestCase):
  """Tests parity between MEX benchmark CSVs and all_metrics.sql."""

  def test_benchmark_csvs_have_identical_unique_metrics(self):
    """Checks both benchmark CSVs define the same unique metric names."""
    value_rows = _read_csv_rows(_BENCHMARK_VALUES_CSV)
    detail_rows = _read_csv_rows(_BENCHMARK_DETAILS_CSV)

    value_names = [row['metric_name'] for row in value_rows]
    detail_names = [row['metric_name'] for row in detail_rows]

    self.assertEqual(
        len(value_names),
        len(set(value_names)),
        'Duplicate metric_name entries found in benchmark_values.csv',
    )
    self.assertEqual(
        len(detail_names),
        len(set(detail_names)),
        'Duplicate metric_name entries found in benchmark_details.csv',
    )
    self.assertEqual(
        set(value_names),
        set(detail_names),
        'benchmark_values.csv and benchmark_details.csv metric_name sets'
        ' differ',
    )

  def test_benchmark_csvs_match_all_metrics_sql(self):
    """Checks benchmark CSV metrics match the AllMetrics CTE in SQL."""
    value_names = {
        row['metric_name'] for row in _read_csv_rows(_BENCHMARK_VALUES_CSV)
    }
    sql_names_list = _extract_all_metrics_sql_names(
        _ALL_METRICS_SQL.read_text(encoding='utf-8')
    )
    sql_names = set(sql_names_list)

    self.assertEqual(
        len(sql_names_list),
        len(sql_names),
        'Duplicate metric_name entries computed in AllMetrics CTE',
    )
    missing_from_sql = sorted(value_names - sql_names)
    missing_from_csv = sorted(sql_names - value_names)
    self.assertEmpty(
        missing_from_sql,
        'Benchmark CSV metrics missing from all_metrics.sql:'
        f' {missing_from_sql}',
    )
    self.assertEmpty(
        missing_from_csv,
        'all_metrics.sql metrics missing from benchmark CSVs:'
        f' {missing_from_csv}',
    )

  def test_benchmark_csv_fields_are_valid(self):
    for row in _read_csv_rows(_BENCHMARK_VALUES_CSV):
      self.assertNotEmpty(row['metric_name'])
      float(row['benchmark'])

    for row in _read_csv_rows(_BENCHMARK_DETAILS_CSV):
      self.assertNotEmpty(row['metric_name'])
      self.assertIn(row['comparison_type'], _VALID_COMPARISON_TYPES)
      self.assertIn(row['metric_level'], _VALID_METRIC_LEVELS)
      self.assertIn(row['priority'], _VALID_PRIORITIES)
      self.assertIn(row['lia_metric'], _VALID_BOOL_STRINGS)


if __name__ == '__main__':
  absltest.main()
