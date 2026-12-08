-- Purpose: Assert that every synthetic case in test_fuzzy_pairs meets its expected RapidFuzz score threshold.
-- Passing condition: 0 rows returned.

select
    case_name,
    kind,
    fuzzy_sort,
    fuzzy_set,
    fuzzy_ratio,
    fuzzy_swap,
    fuzzy_score
from {{ ref('test_fuzzy_pairs') }}
where (case_name = 'address_extra_detail' and fuzzy_set < 100.0)
   or (case_name = 'email_single_typo'    and fuzzy_ratio < 80.0)
   or (case_name = 'email_swapped_typo'   and fuzzy_swap < 90.0)
   or (case_name = 'name_reordered'       and fuzzy_sort < 100.0)
