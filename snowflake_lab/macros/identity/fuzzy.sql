-- Purpose: Install and call the Vectorized Python UDF FUZZY_SCORES in the active target schema.
-- Usage (install once per schema or via CI/CD):
--   dbt run-operation install_fuzzy_scores --target dev
--   dbt run-operation install_fuzzy_scores --target ci

{% macro install_fuzzy_scores() %}
{% call statement('install_fuzzy_scores') %}
create or replace function {{ target.database }}.{{ target.schema }}.fuzzy_scores(
    kind varchar,
    lhs  varchar,
    rhs  varchar
)
returns object
language python
runtime_version = '3.12'
packages = ('pandas', 'rapidfuzz==3.14.1')
handler = 'score_batch'
as
$$
import pandas as pd
from _snowflake import vectorized
from rapidfuzz import fuzz

@vectorized(input=pd.DataFrame, max_batch_size=10000)
def score_batch(df):
    results = []
    for kind, lhs, rhs in zip(df[0], df[1], df[2]):
        if lhs is None or rhs is None:
            results.append(None)
            continue
        if kind == 'EMAIL':
            swapped = max(
                (fuzz.ratio(lhs[k:] + lhs[:k], rhs) for k in range(2, len(lhs) - 1)),
                default=0.0,
            )
            results.append({
                "ratio": round(fuzz.ratio(lhs, rhs), 2),
                "swap": round(swapped, 2),
            })
        else:
            results.append({
                "sort": round(fuzz.token_sort_ratio(lhs, rhs), 2),
                "set": round(fuzz.token_set_ratio(lhs, rhs), 2),
            })
    return pd.Series(results)
$$
{% endcall %}
{% endmacro %}

{% macro fuzzy_scores(kind, lhs, rhs) -%}
    {{ target.database }}.{{ target.schema }}.fuzzy_scores({{ kind }}, {{ lhs }}, {{ rhs }})
{%- endmacro %}
