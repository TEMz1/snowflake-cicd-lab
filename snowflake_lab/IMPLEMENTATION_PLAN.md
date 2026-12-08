# Implementation Plan — Customer Identity Resolution Pipeline (Snowflake + dbt)

Dokumen ini adalah **kontrak arsitektur dan eksekusi** untuk membangun ulang pipeline Identity Resolution (Titan + Nimbus, target skala **25 juta baris**) di Snowflake menggunakan dbt, mengacu pada spesifikasi bisnis [TAMA_Data_Consolidation.html](file:///d:/Tama/Downloads/TAMA_Data_Consolidation.html) dan standar **Medallion Architecture (`raw` / `bronze` → `silver` → `gold`)**.

---

## 0. Open Questions & Assumptions

Hal-hal berikut masih memiliki ambiguitas atau bergantung pada environment production; **jangan menebak diam-diam** — verifikasi sebelum go-live production:

1. **Privilege `CREATE FUNCTION` pada Role CI/CD:**
   - Dari log eksekusi dev sebelumnya, `CICD_DEPLOY_ROLE` belum memiliki privilege `CREATE FUNCTION` pada schema target (`CICD_LAB.DBT_TAMA`).
   - *Aksi yang dibutuhkan:* Admin menjalankan sekali `GRANT CREATE FUNCTION ON SCHEMA <DB>.<SCHEMA> TO ROLE <DEPLOY_ROLE>` agar upgrade ke Vectorized Python UDF (`@vectorized`) bisa dikelola penuh oleh CI/CD.
2. **Custom Schema Routing (`generate_schema_name`) antara `dev` vs `prod`:**
   - *Keputusan untuk latihan/lab saat ini:* Semua 6 model dijalankan di **1 schema dulu** (`CICD_LAB.DBT_TAMA`). Routing ke `SILVER` dan `GOLD` baru diaktifkan saat masuk environment production.
3. **Sumber Production (Titan & Nimbus) vs Snapshot Lab:**
   - Di lab, input berasal dari satu tabel snapshot (sudah ter-decrypt, tanpa kolom watermark `updated_at`). Di production nanti, `stg_member` diganti menjadi `UNION ALL` 2 CTE (Titan 9,6 jt + Nimbus 15,4 jt) dengan fungsi decrypt masing-masing dan watermark incremental **per `source_system`**.
4. **Format Elemen di `PAIR_WITH[]` (`member_id` murni):**
   - *Keputusan:* ID antar sistem sumber (Titan & Nimbus) **dijamin tidak pernah bertabrakan**, sehingga `PAIR_WITH[]` dan kunci output menggunakan **pure `member_id`** (bukan `source_system:member_id`).
5. **Kolom Profil Raw:**
   - *Keputusan:* Gunakan **6 kolom profil raw** sesuai doc HTML (`first_name`, `last_name`, `birth_date`, `phone_number`, `email_address`, `address`).
6. **Kebijakan Split & Soft-Delete:**
   - Incremental sticky-ID di `cdp_master` tidak memecah cluster lama apabila data sumber berubah atau terhapus (`IS_CURRENT_FLAG` berubah).
   - *Asumsi:* Kebijakan awal adalah **sticky-ID (no split)** dengan jadwal *periodic full refresh* atau kolom *soft-delete* terpisah jika dibutuhkan bisnis.
7. **Keamanan Data PII & Masking Policy:**
   - `stg_member` (`silver`) dan `cdp_member_final` (`gold`) menyimpan PII hasil decrypt.
   - *Asumsi:* Masking policy Snowflake dan RBAC (misal BI hanya akses `cdp_master` tanpa PII) dikonfigurasi di level governance Snowflake.
8. **File Prototype CSV Lama (7 Des):**
   - File `models/stg_consolidation_members.sql`, `macros/install_consolidation_text.sql`, `macros/consolidation_normalization.sql`, `seeds/consolidation/*`, dan `scripts/generate_consolidation_data.py` masih ada di working tree.
   - *Asumsi:* Helper yang masih dipakai (`blank_to_null`, `normalize_member_phone`) akan dipindahkan ke `macros/identity/normalize.sql` agar pipeline 6 model berdiri mandiri tanpa ketergantungan pada prototype CSV.

---

## 1. Keputusan Arsitektur & Mapping Medallion

### Prinsip Utama (Skala 25 Juta Baris)
- **Tidak ada `int_member_features` (100–125 jt baris):** Normalisasi dilakukan sekali langsung di `stg_member` (format *wide*, 1 baris per member).
- **Tidak membuat schema baru (`stg`/`int`/`cdp`):** Semua model dipetakan ke schema **`silver`** dan **`gold`** yang sudah ada.
- **3 Pembacaan `stg_member` yang Efisien (Columnar Pruning):**
  1. `int_candidate_groups` → hanya membaca `member_key` + 6 kolom `*_norm`.
  2. `cdp_master` → hanya membaca `member_key`, `source_system`, `member_id` (untuk menyertakan semua singleton).
  3. `cdp_member_final` → membaca 6 kolom raw + kolom `*_norm` (untuk profil raw & flag `MATCH_*`).
- **Isolasi Non-Singleton:** `int_candidate_groups` hanya menyimpan member yang memiliki pasangan di Step 0 (singleton terbuang sejak awal) dan langsung membawa kolom `*_norm` sehingga V1, V2, dan V3 **tidak pernah menyentuh `stg_member` (25 jt) lagi**.
- **Storage Efficiency (`TRANSIENT` vs `PERMANENT`):**
  - `stg_member`, `int_*`, dan `cdp_member_final` → **`TRANSIENT`** (menghindari pembengkakan biaya storage 7 hari Fail-safe akibat full rebuild / merge harian).
  - `cdp_master` → **`PERMANENT`** (`transient=false`), satu-satunya tabel stateful yang membutuhkan proteksi Time Travel & Fail-safe untuk menjaga sejarah ID `user-XXXXXX`.
  - Opsi **`drop_int_tables`** di `on-run-end` hook: `false` di `dev` (mudah debug & audit), `true` di `prod` agar setelah job harian selesai hanya tersisa **3 tabel fisik** (`silver.stg_member`, `gold.cdp_master`, `gold.cdp_member_final`).

### Alur Data (DAG — 6 Model)

```text
[Bronze / Raw] MEMBERS_IDENTITY_LAB_RAW (Lab) | Titan (9,6 jt) + Nimbus (15,4 jt) (Prod)
       │
       ▼
[1] silver.stg_member (TRANSIENT, incremental merge — 25 jt)
       │  6 raw cols + 6 *_norm cols + raw_hash + norm_version
       │
       ├──────────────────────────────────────────────────────────┐
       │ (baca #1: *_norm)                                        │ (baca #2 & #3: keys + raw)
       ▼                                                          │
[2] silver.int_candidate_groups (TRANSIENT, table — non-singleton)│
       │  Step 0 Star Edges + cc_materialize + bawa *_norm        │
       ├──────────────────────────┐                               │
       ▼                          │                               │
[3] silver.int_exact_events       │                               │
       │  V1 (EXACT_3) +          │                               │
       │  V2 (EXACT_2, EXACT_1+A) │                               │
       └──────────┬───────────────┘                               │
                  ▼                                               │
[4] silver.int_fuzzy_events                                       │
       │  V3 bertahap (anti-join) + Vectorized FUZZY_SCORES       │
       └──────────┬───────────────────────────────────────────────┘
                  ▼
[5] gold.cdp_master (PERMANENT, incremental merge — 25 jt)
       │  CC final + sticky ID + superseded_cdp_member + singleton
       ▼
[6] gold.cdp_member_final (TRANSIENT, table — 25 jt)
          Output akhir: parallel aligned arrays + profil raw
```

---

## 2. Struktur File & Konfigurasi `dbt_project.yml`

### Struktur Direktori Target (`snowflake_lab/`)

```text
snowflake_lab/
├── dbt_project.yml
├── IMPLEMENTATION_PLAN.md
├── analyses/
│   ├── oversized_keys.sql                 # Audit key dengan >200 member yang di-skip Step 0
│   ├── profile_step2_groups.sql           # Profiling Step 2: star edges, % non-singleton, distribusi group
│   ├── profile_step4_fuzzy_gate.sql       # Profiling Step 4: jumlah pair exact_count=1 sebelum UDF
│   └── inspect_fuzzy_lab.sql              # Contoh 1 baris per rule fuzzy untuk manual review
├── macros/
│   ├── generate_schema_name.sql           # Routing schema: prod -> silver/gold, dev -> target.schema
│   └── identity/
│       ├── normalize.sql                  # Semua SQL cleaning: phone, email, name, birth, name_birth, address
│       ├── graph.sql                      # cc_materialize (seragam), cleanup_cc_tables, shared evidence helpers
│       ├── fuzzy.sql                      # DDL FUZZY_SCORES (vectorized) & wrapper call macro
│       └── maintenance.sql                # on-run-end auto-drop int_* (toggle via var drop_int_tables)
├── models/
│   ├── identity_lab_source.yml
│   ├── silver/
│   │   ├── stg_member.sql                 # Model 1
│   │   ├── int_candidate_groups.sql       # Model 2
│   │   ├── int_exact_events.sql           # Model 3
│   │   ├── int_fuzzy_events.sql           # Model 4
│   │   └── silver.yml                     # Schema, deskripsi, dan generic tests layer silver
│   └── gold/
│       ├── cdp_master.sql                 # Model 5
│       ├── cdp_member_final.sql           # Model 6
│       └── gold.yml                       # Schema, deskripsi, dan generic tests layer gold
└── tests/
    ├── identity_lab_population.sql
    ├── identity_sql_normalization_golden.sql
    ├── assert_candidate_groups_converged.sql
    ├── non_anchor_exact2.sql
    ├── fuzzy_lab_expected_pairs.sql
    ├── assert_cdp_master_coverage.sql     # 100% member stg_member ada di cdp_master
    ├── assert_cdp_final_coverage.sql      # 100% member & parallel array alignment check
    └── assert_max_cluster_size.sql        # Guardrail ukuran cluster maksimum (cegah ledakan kuadratik)
```

*(File lama yang dihapus saat refactor: `models/identity/int_member_features.sql`, `models/identity/int_v2_entities.sql`, `tests/identity_feature_keys.sql`, `tests/candidate_member_coverage.sql`, `tests/v2_member_coverage.sql` — digantikan test baru sesuai kontrak 6 model).*

### Konfigurasi `dbt_project.yml`

```yaml
vars:
  norm_version: 'norm-v1'
  max_members_per_key: 200
  max_addresses_per_entity: 20
  cc_max_iterations: 128
  max_cluster_size: 500
  # Threshold V3 (dapat dituning tanpa ubah UDF)
  fuzzy_address_threshold: 75
  fuzzy_email_swap_threshold: 90
  fuzzy_email_ratio_threshold: 80
  fuzzy_name_threshold: 90
  # Auto-drop 3 tabel int_* setelah run selesai (false di dev, true di prod)
  drop_int_tables: false

on-run-end:
  - "{{ drop_intermediate_identity_tables() }}"

models:
  snowflake_lab:
    silver:
      +schema: silver
      +transient: true
      stg_member:
        +materialized: incremental
        +cluster_by: ['source_system', 'member_key']
      int_candidate_groups:
        +materialized: table
        +cluster_by: ['group_id']
      int_exact_events:
        +materialized: table
        +cluster_by: ['group_id']
      int_fuzzy_events:
        +materialized: table
        +cluster_by: ['group_id']
    gold:
      +schema: gold
      cdp_master:
        +materialized: incremental
        +transient: false
        +cluster_by: ['cdp_member', 'member_key']
      cdp_member_final:
        +materialized: table
        +transient: true
        +cluster_by: ['cdp_member']
```

---

## 3. Kontrak Detail per Model (6 Model)

---

### Model 1: `models/silver/stg_member.sql`

- **Materialization:** `incremental` (`incremental_strategy='merge'`, `unique_key='member_key'`, `transient=true`).
- **Upstream:** `{{ source('identity_lab', 'members_identity_lab_raw') }}` *(prod: union Titan + Nimbus dengan decrypt)*.
- **Grain:** 1 baris per `member_key` (`source_system || ':' || member_id`).

#### Exact Output Schema
| Kolom | Tipe Snowflake | Keterangan |
| :--- | :--- | :--- |
| `member_key` | `VARCHAR` | Primary key (`source_system \|\| ':' \|\| member_id`), `unique` + `not_null` |
| `source_system` | `VARCHAR` | `'TITAN'` / `'NIMBUS'`, `not_null` |
| `member_id` | `VARCHAR` | ID asli dari sistem sumber, `not_null` |
| `first_name` | `VARCHAR` | Raw decrypted |
| `last_name` | `VARCHAR` | Raw decrypted |
| `birth_date` | `VARCHAR` | Raw decrypted |
| `phone_number` | `VARCHAR` | Raw decrypted |
| `email_address` | `VARCHAR` | Raw decrypted |
| `address` | `VARCHAR` | Raw decrypted |
| `phone_norm` | `VARCHAR` | Nomor HP ternormalisasi (`62...`), NULL jika kosong/tidak valid |
| `email_norm` | `VARCHAR` | Email lowercase trimmed, NULL jika placeholder (`empty`/`nan`/`none`/`null`) |
| `name_norm` | `VARCHAR` | Nama lengkap hasil cleaning & overlap dedup `first_name` + `last_name` |
| `birth_norm` | `DATE` | Tanggal lahir valid (`1677 <= year <= 2262`, exclude `1900-01-01` & `1899-12-01`) |
| `name_birth_norm` | `VARCHAR` | `YYYY-MM-DD\|<name_norm>`, NULL jika `birth_norm` atau `name_norm` NULL |
| `address_norm` | `VARCHAR` | Alamat hasil cleaning singkatan & angka Indonesia |
| `raw_hash` | `VARCHAR` | `SHA2` atas 6 kolom raw untuk deteksi perubahan sumber |
| `norm_version` | `VARCHAR` | Versi aturan normalisasi (`var('norm_version')`, misal `'norm-v1'`) |
| `updated_at` | `TIMESTAMP_NTZ` | `CURRENT_TIMESTAMP()` saat baris ditulis/di-update |

#### Urutan CTE / Pseudocode SQL
```sql
with source_changed as (
    -- 1. Ambil baris baru atau berubah raw_hash dari sumber (prod: filter watermark per source_system dulu)
    select member_key, source_system, member_id,
           first_name, last_name, birth_date, phone_number, email_address, address,
           sha2(to_json(array_construct(first_name, last_name, birth_date, phone_number, email_address, address))) as raw_hash
    from {{ source('identity_lab', 'members_identity_lab_raw') }}
    {% if is_incremental() %}
    where not exists (
        select 1 from {{ this }} old
        where old.member_key = source_system || ':' || member_id
          and old.raw_hash = sha2(to_json(array_construct(first_name, last_name, birth_date, phone_number, email_address, address)))
    )
    {% endif %}
),
{% if is_incremental() %}
re_norm_existing as (
    -- 2. Jika norm_version naik, ambil raw yang SUDAH tersimpan di {{ this }} (tanpa decrypt ulang!)
    select old.member_key, old.source_system, old.member_id,
           old.first_name, old.last_name, old.birth_date, old.phone_number, old.email_address, old.address,
           old.raw_hash
    from {{ this }} old
    where old.norm_version <> '{{ var("norm_version") }}'
      and not exists (select 1 from source_changed s where s.member_key = old.member_key)
),
to_process as (
    select * from source_changed
    union all
    select * from re_norm_existing
),
{% else %}
to_process as (select * from source_changed),
{% endif %}
{{ id_clean_names('to_process') }}, -- menghasilkan CTE full_names(member_key, full_name)
normalized as (
    select p.*,
           n.full_name as name_norm,
           {{ id_normalize_birth_date('p.birth_date') }} as birth_norm,
           {{ id_normalize_email('p.email_address') }} as email_norm,
           {{ id_normalize_phone('p.phone_number') }} as phone_norm,
           {{ id_normalize_address('p.address') }} as address_norm
    from to_process p
    left join full_names n on p.member_key = n.member_key
)
select member_key, source_system, member_id,
       first_name, last_name, birth_date, phone_number, email_address, address,
       phone_norm, email_norm, name_norm, birth_norm,
       iff(birth_norm is not null and name_norm is not null,
           to_char(birth_norm, 'YYYY-MM-DD') || '|' || name_norm, null) as name_birth_norm,
       address_norm, raw_hash, '{{ var("norm_version") }}' as norm_version,
       current_timestamp() as updated_at
from normalized
```

#### Edge Cases
- **Bump `norm_version` tanpa decrypt ulang:** CTE `re_norm_existing` memastikan jika regex berubah (`norm-v1` → `norm-v2`), baris lama langsung dihitung ulang dari kolom raw di `{{ this }}`.
- **Tanggal sentinel:** `1900-01-01`, `1899-12-01`, atau tahun di luar `1677..2262` menghasilkan `birth_norm = NULL` dan `name_birth_norm = NULL`.
- **Placeholder kosong:** Email/nama berisi `'empty'`, `'nan'`, `'none'`, `'null'`, `'n/a'`, karakter berulang (`'xxx'`) menjadi `NULL`.
- **Uniqueness:** Wajib lulus test `unique` + `not_null` pada `member_key` karena `HAVING count(*)` di Step 0 bergantung pada 1 baris = 1 member.

---

### Model 2: `models/silver/int_candidate_groups.sql`

- **Materialization:** `table` (`transient=true`), `pre_hook` memanggil `cc_materialize(...)`, `post_hook` memanggil `cleanup_cc_tables(...)`.
- **Upstream:** `{{ ref('stg_member') }}` *(baca ke-1: hanya `member_key` dan kolom `*_norm`)*.
- **Grain:** 1 baris per `member_key` **khusus non-singleton** (member yang terhubung minimal dengan 1 member lain lewat key valid).

#### Exact Output Schema
| Kolom | Tipe Snowflake | Keterangan |
| :--- | :--- | :--- |
| `group_id` | `VARCHAR` | `MD5(root_member_key)` — fixed 32-char, tanpa global `dense_rank()` sort |
| `member_key` | `VARCHAR` | `unique`, `not_null` |
| `phone_norm` | `VARCHAR` | Dibawa dari `stg_member` |
| `email_norm` | `VARCHAR` | Dibawa dari `stg_member` |
| `name_norm` | `VARCHAR` | Dibawa dari `stg_member` |
| `birth_norm` | `DATE` | Dibawa dari `stg_member` |
| `name_birth_norm` | `VARCHAR` | Dibawa dari `stg_member` |
| `address_norm` | `VARCHAR` | Dibawa dari `stg_member` |

#### Urutan CTE / Pseudocode SQL
```sql
-- depends_on: {{ ref('stg_member') }}
-- Pre-hook: cc_materialize(edges_sql, cc_out_table)
-- edges_sql (Star Edges):
with keys as (
    select member_key, 'P' as attr, phone_norm as value from {{ ref('stg_member') }} where phone_norm is not null
    union all
    select member_key, 'E' as attr, email_norm as value from {{ ref('stg_member') }} where email_norm is not null
    union all
    select member_key, 'N' as attr, name_birth_norm as value from {{ ref('stg_member') }} where name_birth_norm is not null
),
valid as (
    select attr, value, min(member_key) as rep
    from keys
    group by attr, value
    having count(*) between 2 and {{ var('max_members_per_key', 200) }}
),
edges as (
    select k.member_key as a, v.rep as b
    from keys k
    join valid v on k.attr = v.attr and k.value = v.value
    where k.member_key <> v.rep
)
-- Model body SELECT:
select md5(cc.label) as group_id,
       m.member_key, m.phone_norm, m.email_norm, m.name_norm, m.birth_norm, m.name_birth_norm, m.address_norm
from {{ cc_table_name(this) }} cc
join {{ ref('stg_member') }} m on m.member_key = cc.node
```

#### Edge Cases
- **Singleton otomatis tereliminasi:** Tabel `{{ cc_table_name(this) }}` hanya berisi node yang muncul di `edges`. Member tanpa pasangan tidak pernah masuk ke `int_candidate_groups`, V1, V2, atau V3.
- **Oversized keys (`count(*) > 200`):** Key yang terlalu umum (misal nomor call center / email dummy) di-skip oleh `HAVING count(*) between 2 and 200`, dan **wajib diaudit** lewat `analyses/oversized_keys.sql` agar tidak hilang tanpa jejak.
- **Transitivitas antar-key:** Jika M1–M4 share HP (wakil M1) dan M4–M5 share Email (wakil M4), gabungan star edges menghasilkan rantai `M1 — M4 — M5`, dan `cc_materialize` menyatukan M1..M5 ke `group_id` yang sama (`md5(M1)`).

---

### Model 3: `models/silver/int_exact_events.sql`

- **Materialization:** `table` (`transient=true`). Menggunakan `cc_materialize` pada `pre_hook` untuk CC V2 Stage 1 (`EXACT_2`), dengan `post_hook` cleanup.
- **Upstream:** **Hanya `{{ ref('int_candidate_groups') }}`** (tidak membaca `stg_member`).
- **Grain:** 1 baris per event merge (`EXACT_3`, `EXACT_2`, atau `EXACT_1_ADDRESS`).

#### Exact Output Schema
| Kolom | Tipe Snowflake | Keterangan |
| :--- | :--- | :--- |
| `group_id` | `VARCHAR` | Blocking group |
| `merge_rule` | `VARCHAR` | `'EXACT_3'`, `'EXACT_2'`, atau `'EXACT_1_ADDRESS'`, `not_null` |
| `left_members` | `ARRAY` | Daftar `member_key` terurut sisi kiri |
| `right_members` | `ARRAY` | Daftar `member_key` terurut sisi kanan |
| `match_phone` | `NUMBER(1,0)` | `1` jika cocok pada `PHONE`, else `0` |
| `match_email` | `NUMBER(1,0)` | `1` jika cocok pada `EMAIL`, else `0` |
| `match_name_birth` | `NUMBER(1,0)` | `1` jika cocok pada `NAME_BIRTH`, else `0` |
| `match_address` | `NUMBER(1,0)` | `1` jika cocok pada `ADDRESS` (`EXACT_1_ADDRESS`), else `0` |

#### Urutan CTE / Pseudocode SQL
1. **V1 (`EXACT_3`) — Pure SQL Wide:**
   - **WAJIB filter `NOT NULL` ketiga kolom** sebelum `PARTITION BY`:
     ```sql
     select group_id, member_key,
            case when phone_norm is not null and email_norm is not null and name_birth_norm is not null
                 then min(member_key) over (partition by group_id, phone_norm, email_norm, name_birth_norm)
                 else member_key end as v1_id
     from {{ ref('int_candidate_groups') }}
     ```
   - Event `EXACT_3` dicatat untuk setiap `v1_id` yang memiliki `count(*) > 1`: `left_members = [v1_id]`, `right_members = members[1:]`.
2. **Unpivot V2 di Level Entity V1 (Bukan Level Member):**
   - Buat `v1_attrs`: `SELECT DISTINCT group_id, v1_id as entity, attr, value` dari `v1` yang di-unpivot (`phone_norm`, `email_norm`, `name_birth_norm`, `address_norm`, `WHERE value IS NOT NULL`).
3. **V2 Stage 1 (`EXACT_2`):**
   - Self-join `v1_attrs` pada `group_id`, `l.entity < r.entity`, `l.attr = r.attr`, `l.value = r.value` → `HAVING exact_count >= 2`.
   - Jalankan `cc_materialize` pada edges `(a, b)` dari `EXACT_2` untuk membentuk `v2_id` per `v1_id`.
4. **V2 Stage 2 (`EXACT_1_ADDRESS`):**
   - Buat `v2_attrs`: `SELECT DISTINCT group_id, v2_id as entity, attr, value`.
   - Self-join `v2_attrs` → `HAVING exact_count = 1 AND match_address = 1`.
5. **Output Final (`UNION ALL`):**
   - Gabungkan event `EXACT_3`, `EXACT_2`, dan `EXACT_1_ADDRESS`.

#### Edge Cases
- **NULL pada V1:** Baris dengan salah satu dari 3 fitur NULL tidak pernah digabung oleh `PARTITION BY` (tetap `v1_id = member_key`), tapi masih boleh masuk V2 (`EXACT_2` atau `EXACT_1_ADDRESS`).
- **Non-anchor pair `B–C`:** Jika A–B–C masuk grup via HP yang sama, dan hanya B & C yang share Email, self-join `v1_attrs` tetap menemukan pair `B–C` dengan `exact_count = 2` (diverifikasi oleh `tests/non_anchor_exact2.sql`).

---

### Model 4: `models/silver/int_fuzzy_events.sql`

- **Materialization:** `table` (`transient=true`). Menggunakan `cc_materialize` pada `pre_hook` untuk merekonstruksi entitas pasca-V2 dari `int_exact_events`, dengan `post_hook` cleanup.
- **Upstream:** **Hanya `{{ ref('int_candidate_groups') }}` + `{{ ref('int_exact_events') }}`** (tidak membaca `stg_member`).
- **Grain:** 1 baris per pasangan entitas pasca-V2 yang memiliki `exact_count = 1`.

#### Exact Output Schema
| Kolom | Tipe Snowflake | Keterangan |
| :--- | :--- | :--- |
| `group_id` | `VARCHAR` | Blocking group |
| `left_id` | `VARCHAR` | Entity ID sisi kiri (entitas dengan jumlah member lebih besar, tie-break alfabet) |
| `right_id` | `VARCHAR` | Entity ID sisi kanan |
| `left_members` | `ARRAY` | Sorted `member_key` entitas kiri |
| `right_members` | `ARRAY` | Sorted `member_key` entitas kanan |
| `exact_evidence` | `VARCHAR` | `'PHONE'`, `'EMAIL'`, atau `'NAME_BIRTH'` |
| `merge_status` | `VARCHAR` | `'MERGE'` atau `'NO_MATCH'`, `not_null` |
| `merge_rule` | `VARCHAR` | Rule pemenang atau `'NO_RULE_PASSED'`, `not_null` |
| `evidence_left` | `VARCHAR` | Nilai atribut kiri yang memenangkan rule (NULL jika `NO_MATCH`) |
| `evidence_right` | `VARCHAR` | Nilai atribut kanan yang memenangkan rule |
| `fuzzy_score` | `FLOAT` | Skor penentu (`0.0` untuk rule non-fuzzy / `NO_MATCH`) |
| `fuzzy_sort` | `FLOAT` | Skor `token_sort_ratio` (`0.0` jika tidak dihitung) |
| `fuzzy_set` | `FLOAT` | Skor `token_set_ratio` (`0.0` jika tidak dihitung) |
| `fuzzy_ratio` | `FLOAT` | Skor `fuzz.ratio` (`0.0` jika tidak dihitung) |
| `fuzzy_swap` | `FLOAT` | Skor swapped email ratio (`0.0` jika tidak dihitung) |

#### Urutan CTE / Pseudocode SQL (Evaluasi Bertahap + Anti-Join + Dedup UDF)
> **Aturan Keras:** Jangan taruh UDF di dalam satu `CASE WHEN` besar karena Snowflake tidak menjamin short-circuit. Evaluasi wajib dilakukan bertahap dengan `LEFT ANTI JOIN` (`NOT EXISTS`) sehingga setiap tahap hanya mengevaluasi sisa pair yang belum lolos.

1. **`post_v2_entities` & `post_v2_attrs`:**
   - Dari hasil `cc_materialize` atas `int_exact_events`, petakan tiap member di `int_candidate_groups` ke `v2_entity` (member di grup yang belum pernah merge di V1/V2 tetap punya `v2_entity = member_key`).
   - Bangun `post_v2_attrs (group_id, entity, attr, value)` dan batasi jumlah alamat per entity (`qualify row_number() over (partition by entity, attr order by value) <= var('max_addresses_per_entity', 20)` untuk `attr = 'ADDRESS'`).
2. **`candidate_pairs` (`exact_count = 1`):**
   - Self-join `post_v2_attrs` (`HAVING exact_count = 1`), orientasikan `left_id` / `right_id` (jumlah member terbanyak di kiri).
3. **Tahap A — `ADDRESS_FUZZY`:**
   - Ambil pasangan alamat `(lhs, rhs)` dari `candidate_pairs` yang lolos **numeric subset check di SQL** (`nx` kosong OR `ny` kosong OR `nx ⊆ ny` OR `ny ⊆ nx`).
   - **Dedup** distinct `(lhs, rhs)` → panggil `FUZZY_SCORES('ADDRESS', lhs, rhs)` → ambil pemenang per pair dengan `greatest(sort, set) >= var('fuzzy_address_threshold', 75)` → `addr_winners`.
4. **Tahap B1 — `EMAIL` Pure SQL Rules (1–4):**
   - Ambil `remaining_after_addr` = `candidate_pairs` **anti-join** `addr_winners` dengan `exact_evidence <> 'EMAIL'`.
   - Evaluasi di pure SQL (tanpa UDF):
     1. `EMAIL_EQUIVALENT` (`sx = sy AND dx = dy`)
     2. `EMAIL_DIFFERENT_DOMAIN` (`sx = sy`)
     3. `EMAIL_DIGIT_NORMALIZED` (`nx = ny AND digits_x <> digits_y`)
     4. `EMAIL_SWAPPED_PARTS` (`array_generate_range(2, length(nx)-1)` exact swap)
   - Hasil → `email_sql_winners` (skor `0.0` sesuai Master Rule Catalog doc HTML — tidak memanggil UDF).
5. **Tahap B2 — `EMAIL` Fuzzy UDF Rules (5–6):**
   - Ambil `remaining_after_email_sql` = `remaining_after_addr` **anti-join** `email_sql_winners`, filter `least(length(nx), length(ny)) >= 4`.
   - **Dedup** distinct `(nx, ny)` → panggil `FUZZY_SCORES('EMAIL', nx, ny)`:
     5. `EMAIL_FUZZY_SWAPPED_PARTS` (`swap >= var('fuzzy_email_swap_threshold', 90)`)
     6. `EMAIL_LOCAL_FUZZY` (`ratio >= var('fuzzy_email_ratio_threshold', 80)`)
   - Hasil → `email_udf_winners`.
6. **Tahap C — `NAME_FUZZY_DOB_EXACT`:**
   - Ambil `remaining_after_email` = `candidate_pairs` **anti-join** (`addr_winners ∪ email_sql_winners ∪ email_udf_winners`), filter `exact_evidence <> 'NAME_BIRTH'` dan **DOB 100% exact** (`split_part(lhs,'|',1) = split_part(rhs,'|',1)`).
   - **Dedup** distinct `(name_lhs, name_rhs)` → panggil `FUZZY_SCORES('NAME', name_lhs, name_rhs)` → lolos jika `greatest(sort, set) >= var('fuzzy_name_threshold', 90)` → `name_winners`.
7. **Output Final:**
   - `LEFT JOIN` `candidate_pairs` ke gabungan (`addr_winners ∪ email_sql_winners ∪ email_udf_winners ∪ name_winners`). Pair yang tidak lolos satupun menjadi `merge_status = 'NO_MATCH'`, `merge_rule = 'NO_RULE_PASSED'`, semua `fuzzy_* = 0.0`.

#### Edge Cases
- **Skor untuk rule Email SQL 1–4:** Sesuai Section 4 doc HTML (*Master Rule Catalog*), `EMAIL_EQUIVALENT`, `EMAIL_DIFFERENT_DOMAIN`, `EMAIL_DIGIT_NORMALIZED`, dan `EMAIL_SWAPPED_PARTS` menyimpan skor `0.0` (bukan 100) karena tidak menggunakan skor fuzzy.
- **Address numeric subset check:** Membandingkan string angka (`'1'` vs `'01'` ditolak jika beda, kecuali sudah dibersihkan di `address_norm`).

---

### Model 5: `models/gold/cdp_master.sql`

- **Materialization:** `incremental` (`incremental_strategy='merge'`, `unique_key='member_key'`, **`transient=false` / PERMANENT**).
- **Upstream:** `{{ ref('stg_member') }}` *(baca ke-2: `member_key`, `source_system`, `member_id`)*, `{{ ref('int_exact_events') }}`, `{{ ref('int_fuzzy_events') }}` (`where merge_status = 'MERGE'`).
- **Grain:** 1 baris per `member_key` (**100% coverage seluruh 25 juta member**, termasuk singleton).

#### Exact Output Schema
| Kolom | Tipe Snowflake | Keterangan |
| :--- | :--- | :--- |
| `member_key` | `VARCHAR` | Primary key, `unique`, `not_null` |
| `source_system` | `VARCHAR` | `'TITAN'` / `'NIMBUS'`, `not_null` |
| `member_id` | `VARCHAR` | ID asli dari sumber, `not_null` |
| `cdp_member` | `VARCHAR` | Master ID stabil format `user-000001` (zero-padded min 6 digit), `not_null` |
| `superseded_cdp_member` | `VARCHAR` | ID `cdp_member` lama yang pensiun jika cluster ini hasil penggabungan 2 ID lama (NULL jika tidak pernah berubah) |
| `is_singleton` | `BOOLEAN` | `TRUE` jika cluster hanya berisi 1 member |
| `updated_at` | `TIMESTAMP_NTZ` | Timestamp saat baris dibuat atau `cdp_member`-nya berubah |

#### Urutan CTE / Pseudocode SQL (Hitung Penuh, Tulis Selektif)
1. **Pre-hook `cc_materialize` (CC Final Penuh):**
   - Gabungkan seluruh edges dari `int_exact_events` dan `int_fuzzy_events (where merge_status = 'MERGE')`:
     ```sql
     select e.left_members[0]::varchar as a, f.value::varchar as b
     from all_merge_events e,
          lateral flatten(input => array_cat(e.left_members, e.right_members)) f
     where e.left_members[0]::varchar <> f.value::varchar
     ```
   - Output temp CC: `(node, label)` untuk seluruh member yang pernah merge.
2. **`all_members_clustered`:**
   - `LEFT JOIN` semua `member_key` dari `stg_member` ke tabel CC final → `coalesce(cc.label, s.member_key) as cluster_root`, hitung `cluster_size = count(*) over (partition by cluster_root)`.
3. **Penentuan Sticky ID terhadap `{{ this }}`:**
   - `LEFT JOIN` ke `{{ this }}` untuk ambil `old.cdp_member`.
   - Per `cluster_root`, cari `inherited_cdp = min(old.cdp_member)`.
   - Cari nomor urut maksimum yang pernah terbit: `max_seq = coalesce(max(try_to_number(split_part(cdp_member, '-', 2))), 0)` dari `{{ this }}`.
   - Untuk `cluster_root` yang `inherited_cdp IS NULL` (cluster/singleton benar-benar baru), beri nomor urut deterministik:
     `'user-' || lpad((max_seq + row_number() over (order by cluster_root))::varchar, 6, '0')`.
4. **Deteksi `superseded_cdp_member` & Filter Tulis Selektif:**
   - Jika `old.cdp_member IS NOT NULL AND old.cdp_member <> new_cdp_member` → set `superseded_cdp_member = old.cdp_member`; selain itu pertahankan `old.superseded_cdp_member`.
   - Pada mode `is_incremental()`: **`WHERE old.member_key IS NULL OR old.cdp_member <> new_cdp_member OR old.is_singleton <> new_is_singleton`** — hanya menulis baris baru atau yang berubah!

#### Edge Cases
- **2 cluster lama bergabung:** Cluster dengan nomor `user-XXXXXX` lebih kecil menang (`min(old.cdp_member)`), seluruh anggota cluster yang kalah di-update ke ID pemenang dengan `superseded_cdp_member` mencatat ID lama mereka.
- **Anggota baru dengan `member_key` lebih kecil bergabung ke cluster lama:** Anggota baru mewarisi `inherited_cdp` milik cluster lama; ID anggota lama **tidak berubah**.
- **Split tidak ditangani:** Sesuai kebijakan arsitektur (Open Question #6).

---

### Model 6: `models/gold/cdp_member_final.sql`

- **Materialization:** `table` (`transient=true`). Menggunakan `cc_materialize` pada `pre_hook` untuk merekonstruksi keanggotaan V2 (`v2_id`) guna mendeteksi `V2_COMPONENT` *(jika di profil nanti terasa berat, satu-satunya kandidat model ke-7 adalah `int_v2_membership`)*.
- **Upstream:** `{{ ref('cdp_master') }}`, `{{ ref('stg_member') }}` *(baca ke-3: 6 kolom raw + 3 kolom exact `*_norm`)*, `{{ ref('int_exact_events') }}`, `{{ ref('int_fuzzy_events') }}`.
- **Grain:** 1 baris per `member_key` (25 juta baris — 100% coverage).

#### Exact Output Schema (Mengacu Section 5.2 `TAMA_Data_Consolidation.html`)
| Kolom | Tipe Snowflake | Keterangan |
| :--- | :--- | :--- |
| `cdp_member` | `VARCHAR` | Master ID dari `cdp_master` |
| `source_system` | `VARCHAR` | `'TITAN'` / `'NIMBUS'` |
| `member_id` | `VARCHAR` | ID asli sumber |
| `member_key` | `VARCHAR` | `source_system \|\| ':' \|\| member_id` (`unique`, `not_null`) |
| `pair_with` | `ARRAY` | Daftar `member_key` pasangan dalam `cdp_member` yang sama, urut ASC (`[]` jika singleton) |
| `first_name` | `VARCHAR` | Profil raw dari `stg_member` |
| `last_name` | `VARCHAR` | Profil raw dari `stg_member` |
| `birth_date` | `VARCHAR` | Profil raw dari `stg_member` |
| `phone_number` | `VARCHAR` | Profil raw dari `stg_member` |
| `email_address` | `VARCHAR` | Profil raw dari `stg_member` |
| `address` | `VARCHAR` | Profil raw dari `stg_member` |
| `match_phone` | `ARRAY` | Array paralel `0`/`1` apakah `phone_norm` identik dengan `pair_with[i]` |
| `match_email` | `ARRAY` | Array paralel `0`/`1` apakah `email_norm` identik dengan `pair_with[i]` |
| `match_name_birth` | `ARRAY` | Array paralel `0`/`1` apakah `name_birth_norm` identik dengan `pair_with[i]` |
| `merge_rule` | `ARRAY` | Array paralel rule pemenang untuk `pair_with[i]` |
| `match_relation` | `ARRAY` | Array paralel tipe relasi yang mengikuti rule pemenang |
| `fuzzy_score` | `ARRAY` | Array paralel `FLOAT` (`0.0` untuk exact/transitive) |
| `fuzzy_sort` | `ARRAY` | Array paralel `FLOAT` (`0.0` jika tidak dihitung) |
| `fuzzy_set` | `ARRAY` | Array paralel `FLOAT` (`0.0` jika tidak dihitung) |
| `fuzzy_ratio` | `ARRAY` | Array paralel `FLOAT` (`0.0` jika tidak dihitung) |
| `fuzzy_swap` | `ARRAY` | Array paralel `FLOAT` (`0.0` jika tidak dihitung) |

#### Urutan Prioritas Rule & Mapping `MATCH_RELATION` (Sesuai Notebook)
Untuk setiap pasangan `(a, b)` dalam `cdp_member` yang sama (`a <> b`), pilih rule pemenang dengan urutan prioritas **ketat**:

| Prioritas | Sumber / Kondisi | `MERGE_RULE` | `MATCH_RELATION` | Skor Fuzzy |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `int_exact_events` (`EXACT_3`) & keduanya ada di event yang sama | `'EXACT_3'` | `'DIRECT_EXACT'` | `0.0` |
| 2 | `int_exact_events` (`EXACT_2` atau `EXACT_1_ADDRESS`) & satu di `left_members`, satu di `right_members` | `'EXACT_2'` / `'EXACT_1_ADDRESS'` | `'DIRECT_EXACT'` jika `EXACT_2` & kedua sisi 1 member; selain itu `'COMPONENT_LINK'` | `0.0` |
| 3 | `int_fuzzy_events` (`merge_status = 'MERGE'`) & satu di `left_members`, satu di `right_members` | `f.merge_rule` | `'DIRECT_PAIR'` jika kedua sisi 1 member; selain itu `'COMPONENT_LINK'` | Dari `int_fuzzy_events` (atau `0.0` untuk Email SQL 1–4) |
| 4 | Keduanya berada di `v2_id` yang sama (hasil CC `int_exact_events`), tidak termasuk prioritas 1–3 | `'V2_COMPONENT'` | `'COMPONENT_LINK'` | `0.0` |
| 5 | Sisa pasangan dalam `cdp_member` yang sama (hanya mungkin jika `cluster_size >= 3`) | `'TRANSITIVE'` | `'TRANSITIVE'` | `0.0` |

#### Agregasi Parallel Arrays
- Semua `ARRAY_AGG(...)` **wajib** memakai klausa **`WITHIN GROUP (ORDER BY pair_member_key)`** yang identik agar posisi `[i]` pada `pair_with`, `match_*`, `merge_rule`, `match_relation`, dan `fuzzy_*` 100% sinkron.
- Singleton (`is_singleton = TRUE`) tidak masuk CTE pairwise sama sekali — langsung mendapat `ARRAY_CONSTRUCT()` (array kosong `[]`) lewat `COALESCE`.

#### Edge Cases
- **Ledakan kuadratik pasangan:** Cluster dengan 5.000 member menghasilkan `5.000 × 4.999 ≈ 25 juta` baris pasangan terarah! Wajib dilindungi oleh singular test `assert_max_cluster_size.sql` (`<= var('max_cluster_size', 500)`).
- **`TRANSITIVE` pada cluster 2 member:** Tidak boleh pernah terjadi — diuji di `assert_cdp_final_coverage.sql`.

---

## 4. Spesifikasi Macro & UDF

### 4.1. Aturan Regex Snowflake-Safe (`macros/identity/normalize.sql`)
Snowflake menggunakan engine regex POSIX/ICU yang **tidak mendukung lookahead/lookbehind (`(?=...)`, `(?!...)`, `(?<=...)`, `(?<!...)`)**.
- Semua pola di `id_normalize_address`, `id_clean_names`, `id_normalize_phone`, `id_normalize_email`, `id_normalize_birth_date` wajib bebas lookaround (gunakan capture group `\\1`, `\\2`, word boundary `\\b`, dan character classes POSIX `[[:space:]]`, `[[:alpha:]]`, `[[:alnum:]]`).
- Seluruh fungsi cleaning dipusatkan di `macros/identity/normalize.sql` (termasuk `blank_to_null` dan `id_normalize_phone` yang sebelumnya berada di `consolidation_normalization.sql`).
- Parity wajib dijaga dengan fixture `tests/identity_sql_normalization_golden.sql`.

### 4.2. Kontrak Macro `cc_materialize` (`macros/identity/graph.sql`)
- **Kontrak Input:** `edges_sql` (query yang menghasilkan kolom `a VARCHAR, b VARCHAR`), `out_table` (fully-qualified identifier).
- **Kontrak Output:** Tabel `TRANSIENT` `{{ out_table }}` dengan tepat 2 kolom `(node VARCHAR, label VARCHAR)` di mana `label = min(node)` dalam komponen terhubungnya.
- **Penamaan Unik per Model & Invocation:**
  ```jinja
  {% macro cc_table_name(model_relation, suffix='') %}
      {{ model_relation.database }}.{{ model_relation.schema }}.{{ model_relation.identifier }}_cc_{{ invocation_id[:8] | replace('-', '') }}{{ suffix }}
  {% endmacro %}
  ```
- **Algoritma (Pointer Jumping + `ALTER TABLE ... SWAP WITH ...`):**
  ```sql
  execute immediate $$
  declare
      changed integer default 1;
      rounds integer default 0;
      incomplete exception (-20001, 'Identity CC failed to converge');
  begin
      create or replace transient table {{ out }}_sym as
          with e as ({{ edges_sql }})
          select a as src, b as dst from e where a <> b
          union
          select b as src, a as dst from e where a <> b;

      create or replace transient table {{ out }} as
          select distinct src as node, src as label from {{ out }}_sym;

      while (changed > 0) do
          create or replace transient table {{ out }}_nxt as
              with nbr_min as (
                  -- Propagasi min label tetangga + diri sendiri
                  select l.node, least(l.label, coalesce(min(n.label), l.label)) as step1_label
                  from {{ out }} l
                  left join {{ out }}_sym e on e.src = l.node
                  left join {{ out }} n on n.node = e.dst
                  group by l.node, l.label
              )
              -- Pointer jumping: lompat ke label dari label
              select m.node, coalesce(j.label, m.step1_label) as label
              from nbr_min m
              left join {{ out }} j on j.node = m.step1_label;

          select count(*) into :changed
          from {{ out }}_nxt n
          join {{ out }} o on o.node = n.node
          where n.label <> o.label;

          alter table {{ out }} swap with {{ out }}_nxt;
          rounds := rounds + 1;
          if (changed > 0 and rounds >= {{ var('cc_max_iterations', 128) | int }}) then
              raise incomplete;
          end if;
      end while;
  end;
  $$
  ```
- **Cleanup (`post_hook`):** `drop table if exists {{ out }}; drop table if exists {{ out }}_sym; drop table if exists {{ out }}_nxt;` — jika run **gagal**, `post_hook` tidak berjalan sehingga tabel `TRANSIENT` tetap tersedia untuk debugging.
- **Lineage Check:** Wajib verifikasi dengan `dbt ls --select +int_candidate_groups` dan `dbt ls --select +cdp_member_final` (tetap gunakan `-- depends_on: {{ ref(...) }}` bila `ref()` dipanggil di dalam macro hook).

### 4.3. Spesifikasi UDF `FUZZY_SCORES` (`macros/identity/fuzzy.sql`)
- **Status saat ini di lab:** Scalar Python UDF `fuzzy_scores(kind VARCHAR, lhs VARCHAR, rhs VARCHAR) RETURNS OBJECT`, `runtime_version='3.12'`, `packages=('rapidfuzz==3.14.1')`.
- **Target Upgrade (Tahap 4 — Vectorized Python UDF):**
  ```sql
  create or replace function {{ target.database }}.{{ target.schema }}.fuzzy_scores(
      kind varchar, lhs varchar, rhs varchar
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
              results.append({"ratio": fuzz.ratio(lhs, rhs), "swap": round(swapped, 2)})
          else:
              results.append({
                  "sort": fuzz.token_sort_ratio(lhs, rhs),
                  "set": fuzz.token_set_ratio(lhs, rhs),
              })
      return pd.Series(results)
  $$;
  ```
  - Signature tetap identik (`fuzzy_scores(kind, lhs, rhs) -> OBJECT`) sehingga SQL pemanggil tidak perlu berubah saat upgrade dari scalar ke vectorized.

---

## 5. Strategi Profiling & Testing ("Ukur Dulu Baru Bangun")

### 5.1. Metrik Profiling Wajib
Sebelum men-scale ke 25 juta baris, **wajib diukur terlebih dahulu** pada data lab dan sample 1–2 juta:

1. **Profiling Step 2 (`analyses/profile_step2_groups.sql`):**
   - Jumlah total star edges (`edges` count).
   - Persentase member non-singleton (`int_candidate_groups / stg_member`).
   - Jumlah iterasi CC sampai konvergen dan durasi rata-rata per iterasi *(keputusan: lanjut `cc_materialize` hook vs fallback ke Snowpark Python model)*.
   - Distribusi ukuran `group_id` (p50, p95, p99, `MAX(group_size)`).
   - Jumlah key oversized (`> 200` member) via `analyses/oversized_keys.sql`.
2. **Profiling Step 4 (`analyses/profile_step4_fuzzy_gate.sql`):**
   - Jumlah total pasangan entitas pasca-V2 yang lolos gate `exact_count = 1` **sebelum** UDF dijalankan.
   - Breakdown kandidat per tahap (Address, Email SQL, Email UDF, Name+DOB UDF) dan rasio reduksi setelah dedup `(lhs, rhs)`.
   - Jika jumlah pair UDF mencapai jutaan, tuning gate SQL / `max_addresses_per_entity` terlebih dahulu sebelum full run.

### 5.2. Daftar Wajib dbt Tests
| Test | Target Model | Tujuan / Kriteria Lulus (0 rows returned) |
| :--- | :--- | :--- |
| `unique` + `not_null` | `stg_member.member_key` | Wajib agar `HAVING count(*)` Step 0 valid |
| `identity_lab_population` | `stg_member` | Jumlah & kunci populasi lab cocok dengan snapshot |
| `identity_sql_normalization_golden` | `stg_member` | Parity regex cleaning SQL terhadap fixture notebook |
| `unique` + `not_null` | `int_candidate_groups.member_key`, `group_id` | Tidak ada duplikat member di candidate groups |
| `assert_candidate_groups_converged` | `int_candidate_groups` | Tidak ada 2 member berbagi key valid (`2..200`) yang memiliki `group_id` berbeda |
| `non_anchor_exact2` | `int_exact_events` | Pasangan non-anchor `B–C` dalam grup `A–B–C` tetap terdeteksi `EXACT_2` |
| `fuzzy_lab_expected_pairs` | `int_fuzzy_events` | Seluruh 1.000 synthetic fuzzy pairs menghasilkan rule & verdict tepat |
| `unique` + `not_null` | `cdp_master.member_key`, `cdp_member` | Setiap member punya tepat 1 `cdp_member` |
| `assert_cdp_master_coverage` | `cdp_master` | 100% `member_key` di `stg_member` ada di `cdp_master` (termasuk singleton) |
| `assert_max_cluster_size` | `cdp_master` | Tidak ada `cdp_member` yang melebihi `var('max_cluster_size', 500)` |
| `assert_cdp_final_coverage` | `cdp_member_final` | 100% coverage, panjang semua array paralel identik, tidak ada `TRANSITIVE` di cluster 2 member, singleton ber-array `[]` |
| `analyses/oversized_keys.sql` *(opsional test `severity: warn`)* | `stg_member` | Melacak key dengan `> 200` member agar tidak hilang diam-diam |

---

## 6. Roadmap Eksekusi Bertahap (Tahap 1 s/d 5)

Setiap tahap **wajib lulus verifikasi & Acceptance Criteria** sebelum lanjut ke tahap berikutnya.

### Tahap 1: `stg_member` + Konsolidasi Macro Normalisasi
- **Pekerjaan:**
  - Pindahkan helper normalisasi ke `macros/identity/normalize.sql` (mandiri dari prototype CSV).
  - Refactor `models/silver/stg_member.sql` (6 raw + 6 `*_norm` + `raw_hash` + `norm_version` + re-norm dari `{{ this }}`).
  - Hapus `int_member_features.sql` dan pindahkan test golden ke `stg_member`.
  - Setup `dbt_project.yml` & `macros/generate_schema_name.sql`.
- **Command Verifikasi:**
  ```bash
  dbt build --select +stg_member --project-dir snowflake_lab --target dev
  dbt build --select stg_member --project-dir snowflake_lab --target dev
  ```
- **Acceptance Criteria:**
  - Run pertama membangun 22.000 baris, run kedua incremental memproses **0 baris** (idempotent).
  - Test `unique`, `not_null`, `identity_lab_population`, dan `identity_sql_normalization_golden` **PASS 100%**.
  - Tes bump `norm_version` terbukti me-recompute dari `{{ this }}` dengan benar.

### Tahap 2: `int_candidate_groups` (Star Edges + `cc_materialize`) & Profiling Step 2
- **Pekerjaan:**
  - Implementasikan macro seragam `cc_materialize` (pointer jumping + `ALTER TABLE ... SWAP WITH ...` + unique transient per invocation + cleanup `post_hook`).
  - Refactor `models/silver/int_candidate_groups.sql` (star edges, `group_id = md5(root)`, non-singleton only, bawa 6 kolom `*_norm`).
  - Buat `tests/assert_candidate_groups_converged.sql`, `analyses/oversized_keys.sql`, dan `analyses/profile_step2_groups.sql`.
- **Command Verifikasi:**
  ```bash
  dbt ls --select +int_candidate_groups --project-dir snowflake_lab --target dev
  dbt build --select +int_candidate_groups --project-dir snowflake_lab --target dev
  ```
- **Acceptance Criteria:**
  - `dbt ls` menampilkan `stg_member` sebagai upstream `int_candidate_groups`.
  - `assert_candidate_groups_converged` **PASS**, tabel kerja `*_cc_*` bersih terhapus oleh `post_hook`.
  - Laporan profiling Step 2 tercatat (jumlah star edges, % non-singleton, iterasi & waktu CC, ukuran group maks, jumlah oversized keys).

### Tahap 3: `int_exact_events` (V1 Wide + V2 Entity-Level)
- **Pekerjaan:**
  - Refactor `models/silver/int_exact_events.sql` membaca **hanya** `int_candidate_groups`: V1 filter `NOT NULL` ketiga kolom sebelum `PARTITION BY`, V2 unpivot di level `distinct v1_id, attr, value`, CC V2 pakai `cc_materialize`.
  - Hapus `int_v2_entities.sql` (lebur ke temp/CTE internal).
- **Command Verifikasi:**
  ```bash
  dbt build --select +int_exact_events --project-dir snowflake_lab --target dev
  ```
- **Acceptance Criteria:**
  - Jumlah merge `EXACT_3`, `EXACT_2`, dan `EXACT_1_ADDRESS` paritas 100% dengan hasil lab sebelumnya (10.000 merge events pada dataset lab).
  - `non_anchor_exact2` dan semua schema test **PASS**.

### Tahap 4: Profiling Gate V3 → `int_fuzzy_events` (Bertahap Anti-Join + Vectorized UDF)
- **Pekerjaan:**
  - Jalankan `analyses/profile_step4_fuzzy_gate.sql` untuk mengukur jumlah kandidat pair `exact_count = 1` sebelum UDF.
  - Siapkan DDL Vectorized `FUZZY_SCORES` di `macros/identity/fuzzy.sql` (verifikasi privilege `CREATE FUNCTION`).
  - Refactor `models/silver/int_fuzzy_events.sql` membaca **hanya** `int_candidate_groups` + `int_exact_events` dengan alur bertahap anti-join (`ADDRESS_FUZZY` → `EMAIL` SQL 1–4 → `EMAIL` UDF → `NAME_FUZZY_DOB_EXACT`) dan dedup input UDF.
- **Command Verifikasi:**
  ```bash
  dbt build --select +int_fuzzy_events --project-dir snowflake_lab --target dev
  ```
- **Acceptance Criteria:**
  - Profiling V3 tercatat.
  - `fuzzy_lab_expected_pairs` (seluruh 1.000 pasangan sintetis: 250 Address, 250 Email, 250 Name+DOB, 250 No Match) **PASS 100%**.
  - Skor untuk rule Email SQL 1–4 tercatat `0.0` (tanpa memanggil UDF).

### Tahap 5: `cdp_master` + `cdp_member_final` + Uji End-to-End & Auto-Drop Toggle
- **Pekerjaan:**
  - Bangun `models/gold/cdp_master.sql` (`PERMANENT`, incremental merge, CC final penuh, sticky ID, `superseded_cdp_member`, 100% coverage singleton).
  - Bangun `models/gold/cdp_member_final.sql` (`TRANSIENT`, prioritas rule `EXACT_3 → V2 → V3 → V2_COMPONENT → TRANSITIVE`, parallel aligned arrays `ORDER BY pair_member_key`, 6 profil raw).
  - Tambahkan `macros/identity/maintenance.sql` (`drop_intermediate_identity_tables` via `on-run-end`).
  - Tambahkan `assert_cdp_master_coverage`, `assert_cdp_final_coverage`, dan `assert_max_cluster_size`.
- **Command Verifikasi:**
  ```bash
  dbt build --select +cdp_member_final --project-dir snowflake_lab --target dev
  dbt build --select cdp_master --project-dir snowflake_lab --target dev
  ```
- **Acceptance Criteria:**
  - Run pertama & run kedua `cdp_master` menunjukkan **ID stabil 100%** (0 baris berubah pada re-run tanpa data baru).
  - Simulasi penggabungan 2 cluster lama memverifikasi `superseded_cdp_member` terisi dengan benar.
  - Seluruh test end-to-end (`coverage`, `parallel array alignment`, `max_cluster_size`, `fuzzy_lab_expected_pairs`) **PASS 100%**.
  - Simulasi `--vars '{"drop_int_tables": true}'` memverifikasi 3 tabel `int_*` terhapus otomatis dan hanya menyisakan `stg_member`, `cdp_master`, dan `cdp_member_final`.
