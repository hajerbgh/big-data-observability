# Big Data Observability & DataPulse — US Accidents (2016–2023)

**Big Data Engineering · Data Quality · Anomaly Detection · Business Intelligence**

Projet de profilage, de contrôle qualité, de détection d'anomalies et de monitoring décisionnel sur le dataset **US Accidents (2016–2023)**. Les traitements Python utilisent Pandas en lecture par *chunks* afin de borner la mémoire utilisée, et produisent des journaux CSV consommés par **DataPulse**, un tableau de bord interactif Power BI. Cette architecture est adaptée à un traitement local sur fichier ; elle ne prétend pas remplacer un moteur distribué comme Spark pour un cluster ou un débit temps réel élevé.

---

## Table des matières

- [1. Structure du dépôt](#1-structure-du-dépôt)
- [2. Installation](#2-installation)
- [3. Pipeline Python : profiling, qualité, anomalies et micro-lots](#3-pipeline-python--profiling-qualité-anomalies-et-micro-lots)
- [4. Vision & Architecture DataPulse](#4-vision--architecture-datapulse)
- [5. Modèle de données](#5-modèle-de-données)
- [6. Indicateurs clés et mesures DAX](#6-indicateurs-clés-et-mesures-dax)
- [7. Rapport analytique Power BI](#7-rapport-analytique-power-bi)
- [8. Résultats sur les journaux de suivi actuels](#8-résultats-sur-les-journaux-de-suivi-actuels)
- [9. Exécution du rapport](#9-exécution-du-rapport)
- [10. Limites et perspectives](#10-limites-et-perspectives)
- [Références](#références)

---

## 1. Structure du dépôt

```text
big-data-observability/
├── data/
│   ├── US_Accidents_March23.csv
│   ├── batches/                  # Micro-lots écrits par le processeur
│   ├── quality_metrics.csv       # Métriques des règles, par lot
│   ├── alerts_log.csv            # Alertes de volume, drift et outliers
│   ├── performance_log.csv       # Chronométrage et mémoire, par lot
│   └── benchmarks/               # Résultats comparatifs (ex. 100K vs 1M)
├── notebooks/
│   └── data_profiling.ipynb      # Profilage exploratoire
├── src/
│   ├── quality_rules.py          # Contrôles qualité
│   ├── anomaly_detection.py      # Détection d'anomalies et dérive
│   └── batch_processor.py        # Traitement par micro-lots
├── scripts/                      # Benchmarks et régénération des journaux
├── dashboard/
│   ├── DataPulseV4.pbip
│   ├── DataPulseV4.Report/       # Définitions du rapport (PBIR)
│   ├── DataPulseV4.SemanticModel/# Modèle sémantique (TMDL)
│   ├── DataPulse.theme.json
│   ├── setup.ps1
│   ├── assets/                   # Captures d'écran du rapport
│   └── README.md
├── docs/                         # Architecture, DAX et méthodologie
├── tests/                        # Vérifications données et structure rapport
└── requirements.txt
```

Les fichiers de `data/` sont des données locales et ne sont pas suivis par Git.

---

## 2. Installation

Depuis la racine du dépôt :

```powershell
python -m pip install -r requirements.txt
```

---

## 3. Pipeline Python : profiling, qualité, anomalies et micro-lots

### 3.1 Data profiling

Le notebook `notebooks/data_profiling.ipynb` présente les dimensions et types, les valeurs manquantes, les doublons de lignes, les statistiques numériques, les fréquences des principales modalités catégorielles et les valeurs aberrantes numériques par la règle IQR (1,5 × IQR). Il calcule également le profil horaire et peut exporter les métriques qualité.

> **Note mémoire :** le notebook charge le dataset complet en mémoire. Pour une machine limitée en RAM, exécuter plutôt le processeur par lots décrit en section **3.4**.

### 3.2 Règles de qualité

`src/quality_rules.py:run_data_quality_checks` retourne une ligne par règle avec :

- `Rule_Category`, `Target_Attribute`
- `Error_Count`, `Affected_Record_Count`, `Total_Record_Count`
- `Conformity_Rate_%`

Les contrôles portent sur la complétude de chaque attribut, l'unicité des ID sur l'ensemble du flux (index SQLite temporaire sur disque), le format parseable des dates et des champs numériques, les limites physiques de coordonnées (latitude `[-90, 90]`, longitude `[-180, 180]`), la sévérité (entier de `1` à `4`), la plage configurée de température (`-50` à `130 °F`) et l'ordre chronologique strict `Start_Time < End_Time`. Les valeurs manquantes sont traitées par la règle de complétude ; elles ne sont pas comptées une seconde fois comme valeurs invalides ou dates incohérentes.

Les bornes physiques et les champs critiques sont des règles métier à confirmer avec le propriétaire des données avant un usage opérationnel.

### 3.3 Anomalies et dérive

`src/anomaly_detection.py:detect_volume_and_drift_anomalies` produit un DataFrame d'alertes :

- **Volume** : comparaison de chaque décompte quotidien avec la distribution historique quotidienne ; une alerte est émise à partir de `|z-score| >= 3`. Au moins sept jours de référence sont nécessaires. Le processeur exige au moins trois dates dans le lot et exclut ses premier et dernier jours pour limiter les faux positifs dus aux lots qui coupent une journée. L'écart-type est protégé par une borne de type Poisson lorsque les volumes historiques sont constants.
- **Data drift** : Population Stability Index (PSI) sur `Severity`, `Temperature(F)` et `Distance(mi)`. Les intervalles numériques sont définis par les déciles historiques ; un `PSI >= 0,2` déclenche une alerte.
- **Valeurs numériques aberrantes** : limites IQR historiques sur température et distance ; alerte si au moins `1 %` des valeurs courantes sont hors limites.

Dans le processeur, le premier micro-lot fournit la référence aux lots suivants. Il s'agit d'une référence de démarrage, non d'une référence métier certifiée ; pour une surveillance récurrente, enregistrer une période historique stable et représentative.

### 3.4 Traitement par micro-lots

Depuis la racine du dépôt :

```powershell
python -c "from src.batch_processor import simulate_micro_batches; simulate_micro_batches('data/US_Accidents_March23.csv', chunk_size=500000)"
```

La lecture, les contrôles qualité, la détection et l'écriture se font lot par lot. Le processeur génère les métriques qualité pour chaque lot ainsi qu'un journal de performance comprenant les durées de lecture, de contrôles, d'écriture et totale, le débit et la mémoire estimée du DataFrame.

#### Comparer deux tailles de lots

Exécuter les deux configurations séparément ; chaque exécution écrit ses journaux dans son propre dossier pour permettre la comparaison sans écrasement :

```powershell
python -c "from src.batch_processor import simulate_micro_batches; simulate_micro_batches('data/US_Accidents_March23.csv', 100000, 'data/benchmarks/batches_100k', 'data/benchmarks/100k')"
python -c "from src.batch_processor import simulate_micro_batches; simulate_micro_batches('data/US_Accidents_March23.csv', 1000000, 'data/benchmarks/batches_1m', 'data/benchmarks/1m')"
```

Comparer les fichiers `performance_log.csv` produits dans les deux dossiers de journaux. Les temps dépendent du matériel, du cache disque et des autres processus ; conserver la même machine et répéter les mesures pour une comparaison défendable. Ce benchmark relit et réécrit le dataset complet à chaque exécution.

---

## 4. Vision & Architecture DataPulse

A data pipeline should not only process large volumes of information: it should also provide visibility into the reliability of its outputs. Our objective is to make data quality measurable, understandable and actionable.

DataPulse follows a progressive analytical approach: **monitor → identify → investigate → decide**. Rather than displaying every available metric on a single screen, each report page answers a specific question. The interface uses a restrained lavender visual identity, a consistent navigation system and meaningful risk highlights to make technical information easier to interpret.

![DataPulse overview](dashboard/assets/overview.png)

The solution separates data processing from analytical monitoring. The Python layer reads the source CSV in micro-batches, executes quality rules, detects statistical anomalies and records processing statistics. Power BI imports the resulting monitoring logs instead of loading the original multimillion-row dataset into the report.

```mermaid
flowchart TD
    A[US Accidents CSV] --> B[Python / Pandas micro-batches]
    B --> C[Quality rules]
    B --> D[Anomaly and drift detection]
    B --> E[Performance measurements]
    C --> F[Quality metrics CSV]
    D --> G[Alert log CSV]
    E --> H[Performance log CSV]
    E --> I[Benchmark comparison CSV]
    F --> J[Power Query]
    G --> J
    H --> J
    I --> J
    J --> K[Semantic model and DAX]
    K --> L[DataPulse analytical report]
```

| Layer | Role |
|---|---|
| Python / Pandas | Chunk-based processing and statistical controls |
| NumPy | Numerical computations for anomaly and drift detection |
| SQLite | Cross-batch identifier tracking in the main batch processor |
| Power Query (M) | CSV ingestion, typing, readable labels and attribute ordering |
| Semantic model (TMDL) | Tables, relationships and centralized analytical measures |
| DAX | Context-aware KPIs, rankings, simulations and diagnostic messages |
| Power BI (PBIP / PBIR) | Interactive report, navigation, filters and visual analytics |

---

## 5. Modèle de données

The analytical model contains 12 tables, with a shared batch dimension linking the three main monitoring fact tables. Each table has a different grain (the meaning of a single row).

| Table | Grain / role | Source |
|---|---|---|
| `FactQuality` | One quality rule result per batch and target | `data/quality_metrics.csv` |
| `FactAlerts` | One generated statistical alert | `data/alerts_log.csv` |
| `FactPerformance` | One processing summary per batch | `data/performance_log.csv` |
| `FactBenchmark` | One benchmark configuration | `data/benchmarks/comparison.csv` |
| `DimBatch` | One unique batch identifier | Derived from `FactPerformance` |
| `Metrics` | Central collection of 74 DAX measures | Semantic model |
| Five weight tables + `QualityTarget` | Disconnected policy parameters | Generated with Power Query |

```mermaid
flowchart TD
    B[DimBatch] --> Q[FactQuality]
    B --> A[FactAlerts]
    B --> P[FactPerformance]
    Q --> M[Metrics / DAX]
    A --> M
    P --> M
    F[FactBenchmark] -. independent .-> M
    W[Policy parameters] -. selected values .-> M
```

The batch dimension propagates the selected scope across the related facts. The benchmark comparison is kept independent because its batch configurations describe separate processing experiments. Policy tables are also disconnected: their selected values are interpreted by DAX rather than filtering the original observations.

This organization avoids a common analytical error: summing record counts from the quality table, where the same records are counted once for each applicable rule. Record volume is therefore calculated from `FactPerformance`.

---

## 6. Indicateurs clés et mesures DAX

DAX (Data Analysis Expressions) is the calculation layer of the report. Unlike a static column containing a precomputed result, a measure is evaluated in the current filter context. For example, selecting a batch changes the records, quality scores and alerts associated with that selection.

### 6.1 Data volume and rule compliance

```dax
Total Records = SUM(FactPerformance[Record_Count])

Rule Violations = SUM(FactQuality[Error_Count])

Rule Opportunities = SUM(FactQuality[Total_Record_Count])

Compliance Rate =
    IF(
        [Rule Opportunities] > 0,
        1 - DIVIDE([Rule Violations], [Rule Opportunities]),
        BLANK()
    )
```

The compliance rate is the proportion of successful rule checks. Aggregating the numerator and denominator gives larger batches the appropriate influence instead of averaging batch percentages equally. `DIVIDE` and `BLANK()` handle situations where a valid denominator is unavailable.

### 6.2 Five quality dimensions

| Dimension | What it measures |
|---|---|
| Completeness | Presence of expected values |
| Uniqueness | Duplicate accident identifiers |
| Validity | Compliance with allowed values and ranges |
| Consistency | Logical agreement between fields, such as chronological order |
| Conformity | Parseable dates and numeric formats |

Each dimension uses the same compliance measure with a category-specific filter. For example:

```dax
Completeness Score =
    CALCULATE(
        [Compliance Rate],
        FactQuality[Rule_Category] = "Completeness"
    )
```

`CALCULATE` evaluates the measure in a modified filter context while retaining the relevant batch scope. The remaining dimensions follow the same pattern.

### 6.3 Global quality score

The global score assigns equal importance to the five dimensions by default:

**Q = (Completeness + Uniqueness + Validity + Consistency + Conformity) / 5**

```dax
Global Quality Score =
    VAR C = [Completeness Score]
    VAR U = [Uniqueness Score]
    VAR V = [Validity Score]
    VAR S = [Consistency Score]
    VAR F = [Conformity Score]
    RETURN
        IF(
            ISBLANK(C) || ISBLANK(U) || ISBLANK(V) ||
            ISBLANK(S) || ISBLANK(F),
            BLANK(),
            DIVIDE(C + U + V + S + F, 5)
        )
```

We selected equal dimension weights so that completeness, which has many more individual rules, does not automatically dominate the global score. The global score and the aggregate rule compliance rate are intentionally different indicators: the former averages dimensions, while the latter weights every rule opportunity equally.

### 6.4 Alerts and processing performance

```dax
Total Alerts = COALESCE(COUNTROWS(FactAlerts), 0)

High Alerts =
    CALCULATE(
        [Total Alerts],
        KEEPFILTERS(FactAlerts[Severity_Level] = "HIGH")
    )

Total Execution Time = SUM(FactPerformance[Execution_Time_Seconds])

Overall Throughput = DIVIDE([Total Records], [Total Execution Time])

Average Memory Estimate = AVERAGE(FactPerformance[Memory_Usage_MB])
```

`COUNTROWS` counts alert events, not distinct affected accidents. `KEEPFILTERS` intersects the HIGH condition with the user's current severity selection. Throughput uses total records divided by total logged duration, rather than a simple average of batch speeds. Memory is an estimate of DataFrame size, not the peak memory of the entire Python process.

The complete measure definitions are available in [Metrics.tmdl](dashboard/DataPulseV4.SemanticModel/definition/tables/Metrics.tmdl) and the [DAX reference](docs/dax-measures.md).

---

## 7. Rapport analytique Power BI

### Overview — Can we trust our data?

Four headline KPIs summarize record volume, overall quality, completeness and high-severity alerts. The trend reveals differences across batches, while the weakest-attribute chart and dynamic finding direct attention toward the fields requiring investigation.

### Data Quality — What is wrong with our data?

![Data quality analysis](dashboard/assets/data-quality.png)

The five-dimensional compliance table separates quality categories. The completeness heatmap reveals whether missing values are persistent or concentrated in particular batches. Attributes are ordered by dataset-wide missingness, while the priority chart responds to the selected batch scope.

The heatmap is driven by the `Completeness Cell Color` measure: rose below 85%, lavender from 85% to below 99%, and white from 99% upward. These are reporting thresholds, not universal quality standards.

### Anomalies — What unusual changes were detected?

![Anomaly monitoring](dashboard/assets/anomalies.png)

The report analyzes the distribution of generated alerts by batch, anomaly type and severity. The underlying pipeline applies:

| Method | Detection objective | Trigger |
|---|---|---|
| Z-score | Unusual daily record volumes | Absolute Z-score ≥ 3 |
| Population Stability Index (PSI) | Changes in numerical distributions | PSI ≥ 0.2 |
| Interquartile Range (IQR) | Numerical outliers relative to historical bounds | Outlier rate ≥ 1% |

The report does not rerun these statistical algorithms. It interprets their recorded outputs and highlights patterns such as the predominance of volume alerts. A statistical alert indicates a need for investigation, not necessarily a confirmed data defect.

### Performance — Is the processing approach efficient?

![Processing performance](dashboard/assets/performance.png)

This page separates the main processing log from the benchmark comparison. It presents reading and processing times, throughput, mean DataFrame size and the trade-off between 100,000 and 1,000,000 rows per batch. A DAX finding identifies the configuration with the lowest measured processing time and memory estimate.

### Quality Lab — How does our quality policy change the score?

![Quality policy simulation](dashboard/assets/quality-lab.png)

Quality requirements vary according to operational priorities. The Quality Lab allows the analyst to assign relative weights to the five dimensions and select a target between 80% and 100%.

```dax
Completeness Weight = SELECTEDVALUE(WeightCompleteness[Weight], 20)

Selected Target = DIVIDE(SELECTEDVALUE(QualityTarget[Target], 95), 100)
```

The simulated score is a normalized weighted average:

**Qw = (wC × C + wU × U + wV × V + wS × S + wF × F) / (wC + wU + wV + wS + wF)**

Weights range from 0 to 100 in steps of 5. The default is 20 for each dimension and a target of 95%. If every weight is zero, the simulated score is undefined. With equal weights, the simulated and default scores coincide. The policy status compares the simulated overall score with the selected target, and the attribute-level indicator counts completeness scores below that target.

This is a what-if analysis of the existing measurements. It does not modify the raw data, execute new tests or change the Python detection thresholds.

### Batch Investigation — What happened in this batch?

![Batch investigation](dashboard/assets/batch-investigation.png)

A dedicated investigation page provides an independent batch selector and drillthrough navigation. Failed quality rules are ordered by violation count, with category-specific investigation guidance. The alert detail table provides the affected variable, observed metric, reference and original message.

For example, a completeness violation suggests checking source coverage and optional fields, while a consistency violation suggests reviewing timestamps or relationships between fields. These recommendations support investigation rather than automatically repairing data.

---

## 8. Résultats sur les journaux de suivi actuels

The following values correspond to the full batch scope and the default quality policy shown in the report screenshots.

| Indicator | Result |
|---|---:|
| Records monitored | 7,728,394 |
| Batches processed | 8 |
| Global quality score | 99.28% |
| Aggregate rule compliance | 97.52% |
| Completeness | 96.39% |
| Rule violations | 12,840,564 |
| Generated alerts | 1,032 |
| High-severity alerts | 334 |
| Volume-related alerts | 97.4% |
| Total logged execution time | 108.58 s |
| Overall throughput | 71,179 rows/s |
| Average DataFrame size | 1,211.95 MB |

Three findings illustrate why the report is useful:

- **Quality:** a high overall score does not imply every attribute is reliable. End latitude and end longitude are only 55.97% complete, with 0% completeness in the first three batches. Source coverage and optional-field semantics should be investigated before classifying these omissions as defects.
- **Anomalies:** 1,005 of the 1,032 recorded alerts are volume spikes. This concentration motivates a review of the historical baseline and the way records are grouped into batches.
- **Performance:** the 100K configuration recorded 35.05 s of processing time and a 124.3 MB mean DataFrame size, compared with 37.36 s and 1,211.9 MB for the 1M configuration. It is the preferable configuration under these particular measured criteria, not a universal performance conclusion.

The counts of rule violations and alerts must not be interpreted as counts of distinct incorrect accident records. Multiple rules or statistical alerts may concern overlapping observations.

---

## 9. Exécution du rapport

Requirements: Power BI Desktop with support for Power BI Projects, the repository and its four monitoring CSVs. The raw US Accidents dataset is not required to open the report using existing logs.

From the repository root, close Power BI Desktop and run:

```powershell
powershell -ExecutionPolicy Bypass -File .\dashboard\setup.ps1
Invoke-Item .\dashboard\DataPulseV4.pbip
```

The setup script verifies the four CSV files and updates the Power Query source paths to the local repository. Open the project and refresh the data. Select a batch on any of the five main pages to change the monitoring scope, or use the independent investigation page for detailed diagnostics.

---

## 10. Limites et perspectives

The current implementation provides batch-based monitoring from persisted CSV logs. Data refresh is required to reflect new processing results. Quality evolution follows the batch sequence rather than accident-event dates. Detection uses a first-batch historical reference; anomaly accuracy has not been established by a labeled ground-truth experiment. The quality score and policy thresholds are analytical choices. Further work could introduce an explicit historical reference, automated refresh, controlled anomaly tests and record-level diagnostics.

---

## Références

- [Project repository and processing implementation](https://github.com/hajerbgh/big-data-observability)
- [Microsoft Learn — DAX overview](https://learn.microsoft.com/en-us/dax/dax-overview)
- [Microsoft Learn — Star schema and Power BI](https://learn.microsoft.com/en-us/power-bi/guidance/star-schema)
- [Microsoft Learn — Power BI Projects](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview)
- [Microsoft Learn — Drillthrough](https://learn.microsoft.com/en-us/power-bi/create-reports/desktop-drillthrough)
