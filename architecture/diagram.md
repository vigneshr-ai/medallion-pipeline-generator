# architecture/diagram.md
# Pipeline Architecture — customer_pipeline

## Medallion Architecture Flow

```mermaid
flowchart TD
    A[📁 Source CSV\n/data/raw/customers.csv\nLocal or S3] -->|inferSchema=true| B

    subgraph BRONZE ["🟠 BRONZE LAYER"]
        B[ingest.py\nbronze_customers]
        B1{DQ Checks\nDQ001 cust_id not null\nDQ002 cust_email not null}
    end

    B --> B1
    B1 -->|❌ CRITICAL FAIL| ABORT1[🚨 Abort Pipeline]
    B1 -->|✅ PASS| C

    subgraph SILVER ["🔵 SILVER LAYER"]
        C[transform.py\nsilver_customers]
        C1[Transformations\nRename · Cast · Lower · Upper\nto_date · round]
        C2[Filters F001-F003\nExclude INACTIVE\nage not null\nsignup_date >= 2020]
        C3{DQ Checks\nDQ003-DQ011\n9 checks}
    end

    C --> C1 --> C2 --> C3
    C3 -->|❌ CRITICAL FAIL| ABORT2[🚨 Abort Pipeline]
    C3 -->|✅ PASS| D & E

    subgraph GOLD1 ["🟡 GOLD — customer_summary"]
        D[customer_summary.py]
        D1[Filters F004-F005\nrevenue > 0]
        D2[Business Logic\nBL001 total_revenue\nBL002 total_visits\nBL003 avg_order_value\nBL004 age_group\nBL005 customer_segment\nBL006 churn_risk_flag\nBL007 lifetime_value]
        D3{DQ Checks\nDQ012-DQ014}
    end

    subgraph GOLD2 ["🟢 GOLD — regional_summary"]
        E[regional_summary.py]
        E1[Filters F006-F007\nregion not null\ntotal_revenue > 0]
        E2[Business Logic\nBL008 total_revenue\nBL009 region_tier\nBL010 revenue_growth_pct]
        E3{DQ Checks\nDQ015-DQ017}
    end

    D --> D1 --> D2 --> D3
    D3 -->|❌ CRITICAL FAIL| ABORT3[🚨 Abort Pipeline]
    D3 -->|✅ PASS| SF1[(❄️ Snowflake\ncustomer_summary)]

    E --> E1 --> E2 --> E3
    E3 -->|❌ CRITICAL FAIL| ABORT4[🚨 Abort Pipeline]
    E3 -->|✅ PASS| SF2[(❄️ Snowflake\nregional_summary)]

    style A fill:#FF9900,color:#fff
    style BRONZE fill:#FCE4D6
    style SILVER fill:#DEEAF1
    style GOLD1 fill:#FFF2CC
    style GOLD2 fill:#E2EFDA
    style SF1 fill:#29B5E8,color:#fff
    style SF2 fill:#29B5E8,color:#fff
    style ABORT1 fill:#FF4444,color:#fff
    style ABORT2 fill:#FF4444,color:#fff
    style ABORT3 fill:#FF4444,color:#fff
    style ABORT4 fill:#FF4444,color:#fff
```

---

## Layer Summary

| Layer | File | Input | Output | DQ Checks |
|-------|------|-------|--------|-----------|
| Bronze | `src/bronze/ingest.py` | CSV file | `/data/bronze/customers/` | DQ001, DQ002 |
| Silver | `src/silver/transform.py` | Bronze Parquet | `/data/silver/customers/` | DQ003–DQ011 |
| Gold 1 | `src/gold/customer_summary.py` | Silver Parquet | Snowflake: customer_summary | DQ012–DQ014 |
| Gold 2 | `src/gold/regional_summary.py` | Silver Parquet | Snowflake: regional_summary | DQ015–DQ017 |

## Business Logic Applied

| Logic ID | Column | Layer | Rule |
|----------|--------|-------|------|
| BL001 | total_revenue | Gold 1 | sum(revenue) per customer |
| BL002 | total_visits | Gold 1 | sum(visit_count) per customer |
| BL003 | avg_order_value | Gold 1 | avg(revenue) per customer |
| BL004 | age_group | Gold 1 | Young / Mid / Senior |
| BL005 | customer_segment | Gold 1 | High / Mid / Low |
| BL006 | churn_risk_flag | Gold 1 | Y if last visit > 180 days |
| BL007 | lifetime_value | Gold 1 | avg_order_value × visits × 12 |
| BL008 | total_revenue | Gold 2 | sum(revenue) by region |
| BL009 | region_tier | Gold 2 | Top / Mid / Low percentile |
| BL010 | revenue_growth_pct | Gold 2 | MoM % change (needs history) |
