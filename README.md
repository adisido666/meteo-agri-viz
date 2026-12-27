# 基于 Spark 的农业气候区划与作物适宜播期推算系统

> **Spark-based Agricultural Meteorological Big Data Analysis and Visualization System**
>
> 以 **NASA POWER 农业气象（Agroclimatology）公开数据集** 为数据源，用 **Apache Spark** 完成
> 全国 9 大农业区 45 个监测点、2015–2024 年逐日气象要素的分布式清洗、指标核算、干旱监测、
> 灾害识别、气候区划与作物适宜性评价，并通过 **FastAPI + ECharts** 输出可视化分析大屏。

## 运行截图

| 可视化大屏总览 | 气候区划与作物适宜性 |
|---|---|
| ![大屏总览](docs/screenshots/01_dashboard.png) | ![气候区划](docs/screenshots/02_zone_suitability.png) |

| 站点农事日历 | 月降水预测与模型评估 |
|---|---|
| ![农事日历](docs/screenshots/03_station_calendar.png) | ![月降水预测](docs/screenshots/04_forecast.png) |

| 接口健康检查 | 系统测试 |
|---|---|
| ![健康检查](docs/screenshots/05_health_check.png) | ![测试结果](docs/screenshots/06_pytest.png) |

> 部署步骤与运维说明见 [docs/部署说明.md](docs/部署说明.md)；用户操作路径见
> [docs/screenshots/08_user_path_flow.png](docs/screenshots/08_user_path_flow.png)。

---

## 一、系统定位

农业气象数据具有 **体量大、维度多、时空连续、要素耦合** 的特征，传统单机处理方式在数据规模、
计算效率和分析深度上都难以满足现代农业精细化管理的需求。本系统面向以下业务问题：

| 业务问题 | 系统能力 |
|---|---|
| 一个地区到底有多少农业气候资源？ | 积温、生长季、无霜期、降水、辐射、干燥度六维核算 |
| 什么时候旱、旱到什么程度？ | SPI-1/3/12 标准化降水指数 + 连续无降水日数 + 干旱等级划分 |
| 主要的气象灾害风险在哪、怎么变？ | 高温热害、低温冷害、霜冻、干热风、暴雨、连阴雨、大风七类灾害识别 |
| 气候在往哪个方向变？变多快？ | 气候倾向率（线性回归）+ Mann-Kendall 非参数趋势检验 |
| 这个地区适合种什么？ | KMeans 气候区划 + 梯形隶属度作物适宜性评价与 TOP3 推荐 |
| 什么时候播种、什么时候收？ | 稳定通过界限温度的初终日 → 播种期/移栽期/齐穗期/收获期农事日历 |
| 未来 12 个月的降水怎么走？ | 岭回归月降水预测（按年份留出评估，MAE / RMSE / R²，附去年同月基线对照） |

---

## 二、技术架构

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  数据源层   NASA POWER Agroclimatology (community=AG)                        │
│             T2M / T2M_MAX / T2M_MIN / T2MDEW / PRECTOTCORR / RH2M           │
│             ALLSKY_SFC_SW_DWN / WS2M / EVPTRNS / GWETROOT                    │
│             45 站点 × 3653 日 × 10 要素 = 164,385 条逐日记录                 │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │  scripts/01_download.py（带重试与本地缓存）
┌───────────────────────────────▼──────────────────────────────────────────────┐
│  ETL 层     scripts/02_etl.py —— Spark SQL                                   │
│             物理界限校验 → 气温三要素一致性修正 → 时序缺口线性插补            │
│             → 时间维度派生 → Parquet 列式存储（清洗层）                      │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │  data/processed/daily_clean/
┌───────────────────────────────▼──────────────────────────────────────────────┐
│  分析层     spark_jobs/ —— Spark SQL + Spark MLlib + pandas UDF              │
│                                                                              │
│   job1 农业气候资源核算      job2 干旱监测与 SPI（Gamma 分布拟合）           │
│   job3 农业气象灾害识别      job4 气候倾向率 & Mann-Kendall 检验             │
│   job5 气候区划 & 适宜性     job6 作物农时窗口诊断                           │
│   scripts/05_forecast.py     月降水岭回归预测（按年份留出评估）              │
│                                                                              │
│   调度：scripts/03_run_pipeline.py（按依赖关系串行编排）                     │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │  output/*.json（分析结果集市，27 张结果表）
┌───────────────────────────────▼──────────────────────────────────────────────┐
│  服务层     backend/app.py —— FastAPI                                        │
│             读结果集市 + mtime 缓存 + 二次组装 → REST API（40+ 接口）        │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │  HTTP / JSON
┌───────────────────────────────▼──────────────────────────────────────────────┐
│  可视化层   frontend/ —— Apache ECharts 5.5                                  │
│             全国站点分布图 / 气候带划分 / 区域雷达 / 年际演变 / 倾向率        │
│             SPI 时空热力图 / 灾害演变 / 区划散点 / 适宜性矩阵 / 农事日历      │
│             站点钻取 / 6 张明细数据表                                        │
└──────────────────────────────────────────────────────────────────────────────┘
```

**分层设计要点**：分析层与服务层通过「结果集市」解耦 —— Spark 作业只负责生产
`output/*.json`，服务层只负责消费。因此 Spark 集群可以独立扩容、重跑、甚至迁移到 YARN，
Web 服务无需任何改动。

---

## 三、目录结构

```
agri-meteo-spark/
├── README.md                     本文档
├── requirements.txt              Python 依赖（含版本约束说明）
├── config/
│   └── stations.json             45 个农业气象监测点 + 9 大农业区定义
├── scripts/
│   ├── 01_download.py            数据采集（NASA POWER API，含缓存与重试）
│   ├── 02_etl.py                 Spark ETL：清洗、质控、插补、Parquet 落盘
│   ├── 03_run_pipeline.py        分析流水线调度器
│   ├── 04_import_mysql.py        结果导入 MySQL（星型模型 + res_* 宽表）
│   └── 05_forecast.py            月降水岭回归预测与留出评估
├── spark_jobs/
│   ├── common.py                 SparkSession / 数据加载 / 结果落盘 / 行业常量
│   ├── job1_agro_resource.py     农业气候资源核算
│   ├── job2_drought.py           干旱监测与 SPI 标准化降水指数
│   ├── job3_extreme.py           农业气象灾害与极端事件识别
│   ├── job4_trend.py             气候倾向率与 Mann-Kendall 趋势检验
│   ├── job5_zone.py              农业气候区划与作物适宜性评价（MLlib KMeans）
│   └── job6_crop_window.py       作物关键农时窗口诊断
├── backend/
│   └── app.py                    FastAPI 服务层
├── frontend/
│   ├── index.html                可视化分析大屏
│   ├── css/style.css             浅色主题样式表
│   ├── js/dashboard.js           15 个图表的渲染逻辑与 6 张明细表
│   ├── js/forecast.js            月降水预测图表（站点切换）
│   ├── vendor/echarts.min.js     ECharts 5.5.1（本地化，可离线运行）
│   └── data/china.json           全国行政区划边界（含南海诸岛及十段线）
├── data/
│   ├── raw/                      原始数据（CSV + 接口 JSON 快照，可追溯）
│   └── processed/daily_clean/    清洗后的 Parquet 列式存储
└── output/                       分析结果集市（CSV + JSON，前端数据源）
```

---

## 四、快速开始

> 完整的部署、MySQL 配置与运维说明见 [docs/部署说明.md](docs/部署说明.md)。

### 4.1 环境准备

| 组件 | 要求 | 说明 |
|---|---|---|
| Python | 3.10 – 3.12 | 本项目验证环境为 Python 3.12（PySpark 3.5 官方支持上限 3.12） |
| JDK | 8 / 11 / 17 | Spark 运行必需，需配置 `JAVA_HOME` |
| 内存 | ≥ 4 GB | 本地模式 `local[*]` |
| MySQL | 8.0（可选） | 配置后优先读 MySQL 结果集市，未配置时自动回落 JSON |

```bash
# 1) 安装依赖
pip install -r requirements.txt

# 2) 配置 JAVA_HOME（Windows 示例）
set JAVA_HOME=D:\jkd8
# Linux / macOS:  export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
```

### 4.2 四步跑通

```bash
# ① 采集真实农业气象数据（约 5 分钟，45 个 API 请求）
python scripts/01_download.py

# ② 执行 Spark ETL 清洗（生成 Parquet 清洗层）
python scripts/02_etl.py

# ③ 运行全部分析作业（job1 - job6 + 月降水预测，约 3-5 分钟）
python scripts/03_run_pipeline.py

# ④ 启动服务并打开可视化大屏
python backend/app.py
#    浏览器访问 http://127.0.0.1:8000
#    接口文档     http://127.0.0.1:8000/docs
```

也可以只跑指定的分析阶段：

```bash
python scripts/03_run_pipeline.py job2 job3         # 只跑干旱与灾害
python scripts/03_run_pipeline.py --skip-etl        # 跳过 ETL
```

### 4.3 切换到 Spark 集群

无需改代码，通过环境变量切换运行模式：

```bash
# YARN 模式
set SPARK_MASTER=yarn
set SPARK_SHUFFLE_PARTITIONS=200
set SPARK_DRIVER_MEMORY=8g
python scripts/03_run_pipeline.py --skip-etl

# Standalone 集群
set SPARK_MASTER=spark://master:7077
```

`spark_jobs/common.py` 中的 `get_spark()` 统一管理 Session 构建，所有作业共用同一套配置。

---

## 五、核心算法说明

### 5.1 农业气候资源核算（job1）

| 指标 | 公式 | 农学意义 |
|---|---|---|
| ≥10℃ 活动积温 | `Σ T`（仅累计 T ≥ 10℃ 的日平均气温） | 喜温作物的热量供给总量，**农业气候区划主用口径** |
| ≥0℃ 活动积温 | `Σ max(T, 0)` | 耐寒作物的热量指标 |
| ≥10℃ 有效积温 | `Σ (T − 10)`（T ≥ 10℃） | 作物发育速率指标 |
| ≥10℃ 生长期日数 | `COUNT(T ≥ 10℃)` | 喜温作物可生长天数 |
| 无霜期 | `COUNT(T_min > 0)` | 露地栽培安全期 |
| 干燥度 | `Σ ET₀ / Σ P` | >1 表示水分亏缺，需灌溉 |
| 农业气候带 | 按 ≥10℃ 活动积温阈值划分 | 寒温带→中温带→暖温带→北亚热带→中亚热带→南亚热带→热带 |

> **口径说明**：中国农业气候区划使用「活动积温」（界限温度期间日平均气温直接累加），
> 与作物模型常用的「有效积温」（累计超出基点温度的部分）是两个不同指标，不可混用。
> 本系统两者均计算并分别落库。参照值：北京 ≥10℃ 活动积温约 4200、广州约 7000、
> 海口约 8800 ℃·d。

### 5.2 标准化降水指数 SPI（job2）

McKee 等（1993）提出，是国际通用的干旱监测指标：

```
① 对站点某月降水序列拟合 Gamma 分布 → 得到形状参数 α、尺度参数 β
② 计算累积概率 G(x) = ∫₀ˣ [1/(βᵅΓ(α))] · t^(α−1) · e^(−t/β) dt
③ 混合分布修正（处理降水为 0 的概率堆积点）：H(x) = q + (1−q)·G(x)
④ 经标准正态反函数标准化：SPI = Φ⁻¹(H(x))
```

**分级标准**（参照 GB/T 20481-2017《气象干旱等级》）：

| SPI | 等级 | SPI | 等级 |
|---|---|---|---|
| ≥ 2.0 | 特涝 | −1.0 ~ 1.0 | 正常 |
| 1.5 ~ 2.0 | 重涝 | −1.5 ~ −1.0 | 轻旱 |
| 1.0 ~ 1.5 | 轻涝 | −2.0 ~ −1.5 | 中旱 |
| | | ≤ −2.0 | 重旱 / 特旱 |

实现上使用 `groupBy().applyInPandas()` 做分组并行 —— 每个站点在一个 executor 上独立完成
Gamma 拟合，站点数可线性扩展。

### 5.3 气候倾向率与 MK 检验（job4）

- **气候倾向率**：最小二乘线性回归斜率 × 10，即「每 10 年变化量」。
  由 Spark 内置聚合函数 `regr_slope(y, x)` / `regr_r2(y, x)` 分布式计算。
- **Mann-Kendall 非参数检验**：不要求数据服从特定分布，对异常值稳健。

```
S = Σ_{i<j} sgn(x_j − x_i)
Var(S) = [n(n−1)(2n+5) − Σ t(t−1)(2t+5)] / 18      （t 为结的重复数）
Z = (S−1)/√Var(S)  (S>0) ;  (S+1)/√Var(S)  (S<0) ;  0  (S=0)
```

`|Z| > 1.96` 通过 0.05 显著性水平，`|Z| > 2.58` 通过 0.01 显著性水平。

### 5.4 气候区划与适宜性评价（job5）

**区划部分**

- **特征工程**：年均温、≥10℃ 活动积温、生长季长度、无霜期、年降水、年辐射、干燥度（7 维）
- **标准化**：`StandardScaler(withMean=True, withStd=True)`，消除量纲影响
- **聚类**：`KMeans`，候选 k ∈ [5, 8]
  - 下界 5：区划数过少（k=3~4）会把「华北平原」与「青藏高原」并入同一气候区，无法指导分区作物布局
  - 上界 8：仅 45 个样本，k 过大会导致单区站点数过少、区划不稳定
  - 区间内以**轮廓系数**最大者择优，同时报告 **Calinski-Harabasz** 与 **Davies-Bouldin** 指数交叉验证
- **区划命名**：按簇内积温中位数降序重编号，并拼接农业气候带与主导农业区

**适宜性评价部分 —— 双因子模型**

基础适宜度（气候资源匹配度，梯形隶属度）：

```
base = 0.45·s(≥10℃积温) + 0.30·s(年降水) + 0.25·s(生长期均温)
```

限制因子（**李比希最小因子律 / Liebig's law of the minimum**）：

```
L = min( L_越冬 , L_无霜期 , L_生长期 )
适宜度 = base × L
```

> **为什么要引入限制因子？** 作物分布的边界往往由**最不利的那个因子**决定，而不是各因子的
> 平均表现。黑龙江的积温（≈3000 ℃·d）与降水（≈550 mm）同华北差异并不悬殊，但一月均温
> 低至 −18℃，冬小麦根本无法安全越冬。若只看加权平均，模型会给出「冬小麦适宜度 0.85」
> 这样的错误结论。乘性限制因子正是用来堵住这类漏洞 —— 越冬可行的地区才允许表现为适宜区。
>
> 同理，温度维度使用**生长期均温**而非年均温：哈尔滨年均温仅 4.3℃，但生长期（≥10℃ 期间）
> 均温约 19℃，完全适合玉米生长。用年均温会严重误判高纬度产粮区。

模型输出的合理性可自检：拉萨 → 青稞/春小麦；石河子 → 春玉米/棉花；佳木斯 → 春玉米/大豆/
春小麦；广州 → 甘蔗/籼稻。

### 5.5 作物农时窗口（job6）

**滑动平均法**判定「稳定通过」界限温度：

```
① 对日均气温做 5 日滑动平均 → MA₅
② 稳定通过阈值 T 的初日 = MIN{ doy | MA₅(doy) ≥ T 且其后连续 5 日 MA₅ 均 ≥ T }
```

| 界限温度 | 农学用途 |
|---|---|
| ≥5℃ 初日 | 冬小麦返青、早春作物起始 |
| ≥10℃ 初日 | 玉米/水稻/大豆适宜播种期起始 |
| ≥12℃ 初日 | 棉花等强喜温作物播种 |
| ≥15℃ 初日 | 水稻移栽安全起始 |
| ≥20℃ 终日 | 水稻安全齐穗期上限 |

### 5.6 月降水预测（05_forecast）

在 `output/spi_monthly.json` 的月降水序列上训练 **Ridge 岭回归**（alpha=10）。

- **特征**：站点与月份独热编码，加上前 1 个月降水、去年同月降水、前 3 个月平均降水（数值特征做标准化）
- **划分**：按年份留出最后两年（2023–2024）做逐月单步评估，训练集 3,780 个样本、测试集 1,080 个样本
- **评估**：MAE 39.099 mm、RMSE 64.688 mm、R² 0.5937；去年同月基线为 MAE 45.451 mm、RMSE 73.416 mm、R² 0.4767
- **预测**：评估完成后用全部历史重新拟合，递推 2025 年 12 个月，45 站共 540 行

递推 12 个月的误差会逐步累积，留出集单步指标不能代表全年递推的准确率。

---

## 六、灾害识别指标（job3）

| 灾害 | 判定指标 | 依据 |
|---|---|---|
| 高温热害 | `T_max ≥ 35℃` / `≥ 38℃` 日数；灌浆期（7–8 月）≥35℃ 日数 | 中国气象局高温标准 |
| 延迟型冷害 | 月均温距平 ≤ −1.0℃ 的月数 | 东北冷害指标 |
| 障碍型冷害 | 夏季（7–8 月）`T_mean ≤ 17℃` 日数 | 水稻/玉米冷害 |
| 霜冻 | `T_min ≤ 0℃` 日数、春季/秋季霜冻日数 | 农业气象灾害标准 |
| 干热风 | `T_max ≥ 32℃` 且 `RH ≤ 30%` 且 `WS ≥ 3 m/s` | 华北冬小麦干热风指标 |
| 暴雨洪涝 | 日降水 `≥25 / 50 / 100 mm` 日数 | 降水量级标准 |
| 连阴雨 | 连续 ≥3 天降水 ≥0.1 mm 的过程数 | 游程编码识别 |
| 大风 | `WS ≥ 10.8 m/s`（6 级）日数 | 风力等级标准 |

**综合灾害风险指数**：各类灾害年均值经阈值归一化后加权求和（高温 0.30、冷害 0.15、
霜冻 0.15、干热风 0.15、暴雨 0.15、大风 0.10），并映射为「低 / 中 / 中高 / 高」四档。

---

## 七、REST API 接口

启动服务后访问 `/docs` 查看交互式文档。主要接口：

| 模块 | 接口 | 说明 |
|---|---|---|
| 元数据 | `GET /api/meta` | 系统与数据源元信息 |
| | `GET /api/overview` | 大屏概览指标 |
| | `GET /api/quality` | 数据质量报告 |
| 气候资源 | `GET /api/resource/station` | 站点多年平均气候资源 |
| | `GET /api/resource/year` | 站点 × 年 气候资源 |
| | `GET /api/resource/thermal-belts` | 农业气候带汇总 |
| | `GET /api/resource/regions` | 农业区资源汇总 |
| 干旱 | `GET /api/drought/spi` | 逐月 SPI 序列 |
| | `GET /api/drought/stats` | 站点干旱频次统计 |
| | `GET /api/drought/events` | 区域逐年干旱事件 |
| | `GET /api/drought/national` | 全国逐年干旱演变 |
| 灾害 | `GET /api/extreme/events` | 站点逐年灾害事件 |
| | `GET /api/extreme/summary` | 站点灾害风险画像 |
| | `GET /api/extreme/national` | 全国逐年灾害演变 |
| | `GET /api/extreme/region` | 区域灾害对比 |
| 趋势 | `GET /api/trend` | 站点倾向率与 MK 检验（可按 variable / region 过滤） |
| | `GET /api/trend/national` | 全国气候倾向率 |
| | `GET /api/trend/region` | 区域气候倾向率 |
| 区划 | `GET /api/zone` | 站点气候区划 |
| | `GET /api/zone/profile` | 气候区画像 |
| | `GET /api/zone/suitability` | 作物适宜性矩阵 |
| | `GET /api/zone/recommendation` | 站点作物布局推荐 |
| 农时 | `GET /api/crop/window` | 站点逐年农时窗口 |
| | `GET /api/crop/calendar` | 站点农事日历 |
| | `GET /api/crop/sowing-trend` | 播种期年际推移 |
| 预测 | `GET /api/forecast/precipitation` | 月降水预测与留出评估（可按 station_id 过滤） |
| 通用 | `GET /api/table/{name}` | 按表名直接访问结果集市 |

---

## 八、数据源说明

**NASA POWER Project — Agroclimatology（农业气象）数据集**

- 官方地址：<https://power.larc.nasa.gov/>
- 数据类别：`community=AG`，专为农业与气候研究设计的再分析数据产品
- 时空分辨率：逐日、0.5° × 0.625°（MERRA-2 同化 + SYN1DEG 地面观测）
- 授权：公开、免费、无需 API Key
- 要素：气温（均值/最高/最低）、露点、降水、相对湿度、太阳辐射、风速、
  参考作物蒸散（FAO-56 Penman-Monteith）、根区土壤湿度

**监测点布设**：覆盖东北平原、华北平原、长江中下游、四川盆地、华南、云贵高原、
西北灌溉农业区、黄土高原旱作区、青藏高原共 9 大农业区 45 个监测点，
按《中国综合农业区划》确定，并标注各地主导作物。

**地图数据**：全国行政区划边界数据（含南海诸岛及十段线），仅用于专题图底图，
符合国家地图表示规范。

---

## 九、常见问题

**Q: 报错 `JAVA_HOME is not set`？**
配置 JDK 环境变量，并把 `JAVA_HOME` 指到 JDK 根目录（不是 `bin` 目录）。

**Q: 报错 `Did not find winutils.exe` / `Unable to load native-hadoop library`？**
Windows 下 Spark 的常见警告。本系统已做过规避：所有落盘都走 pandas/pyarrow 本地文件，
读取清洗层时**逐个读取 Parquet 文件而非读取目录**（读目录会触发
`HadoopFSUtils.parallelListLeafFiles → fs.listStatus`，进而依赖 winutils.exe）。
因此这两条警告可以直接忽略，不影响任何功能。

**Q: 报错 `distutils` 缺失 / `No module named 'distutils'`？**
Python 3.12 起标准库移除了 `distutils`，而 PySpark 3.5 的 `toPandas()` /
`createDataFrame()` 仍依赖 `distutils.version.LooseVersion`。安装 `setuptools`
即可（它通过 `_distutils_hack` 提供兼容层），`requirements.txt` 已包含。

**Q: 报错 `Python worker exited unexpectedly (crashed)` / 自定义 UDF 失败？**
部分 Windows 环境下 PySpark 的 Python worker 进程池无法正常启动（标量 UDF、
`applyInPandas` 均会崩溃）。本系统已在架构上规避：
**不使用任何 Python UDF / pandas UDF**，RDD 级别的计算全部由 Spark SQL 内置函数
与 MLlib 完成，仅在驱动端用 pandas / scipy 处理小规模数值求解。
这样在有无 worker 支持的环境下都能运行。

**Q: 报错 `PARSE_SYNTAX_ERROR ... Syntax error at or near '年'`？**
Spark SQL 的标识符解析器不接受未加引号的 CJK 字符。所有中文列别名/列引用必须用
反引号包裹，例如 ``ROUND(AVG(gdd10), 0) AS `年均积温` ``。

**Q: pandas 版本冲突？**
必须使用 pandas 2.x。pandas 3.0 的字符串 dtype 与 `groupby.apply` 语义变更会导致
PySpark 3.5 的 `createDataFrame` 失败。`requirements.txt` 已锁定为 2.2.3。

**Q: 首次采集很慢？**
45 个站点的 API 请求，每个约 3–7 秒，合计 5 分钟左右。响应会缓存到
`data/raw/json/`，重跑时直接读缓存。

**Q: 前端图表空白？**
确认已执行 `python scripts/03_run_pipeline.py` 生成 `output/*.json`；
确认 `frontend/vendor/echarts.min.js` 与 `frontend/data/china.json` 存在。

**Q: 服务返回 404「结果表 xxx 不存在」？**
说明该分析作业尚未运行。执行 `python scripts/03_run_pipeline.py` 跑完全部作业，
或单独运行某个阶段。

---

## 十、结果集市（output/）

27 张分析结果表，每张同时输出 CSV（人工查看）、JSON（前端消费）、Parquet（作业间交换）三种形态：

| 表名 | 行数 | 说明 |
|---|---|---|
| `agro_resource_year` | 450 | 站点 × 年 农业气候资源 |
| `agro_resource_station` | 45 | 站点多年平均气候资源与气候带 |
| `thermal_belt_summary` | 7 | 农业气候带汇总 |
| `region_resource_summary` | 9 | 农业区资源汇总 |
| `spi_monthly` | 5,400 | 站点 × 月 SPI-1/3/12 |
| `drought_stats` | 45 | 站点干旱频次统计 |
| `drought_events` / `drought_national_yearly` | 90 / 10 | 区域与全国干旱演变 |
| `extreme_events` | 450 | 站点 × 年 七类灾害频次 |
| `extreme_summary` / `extreme_national` / `extreme_region` | 45 / 10 / 9 | 灾害风险画像与汇总 |
| `climate_trend` | 315 | 站点 × 要素 气候倾向率与 MK 检验 |
| `trend_national` / `trend_region` | 7 / 63 | 全国与区域倾向率汇总 |
| `climate_zone` / `zone_profile` / `zone_k_selection` | 45 / 7 / 4 | 气候区划与 k 择优过程 |
| `crop_suitability` / `crop_recommendation` | 84 / 45 | 适宜性矩阵与作物布局推荐 |
| `crop_window` / `crop_calendar` / `sowing_trend` | 450 / 45 / 43 | 农时窗口与播种期推移 |
| `region_crop_calendar` | 9 | 区域农事日历 |
| `quality_report` / `station_coverage` | 1 / 45 | 数据质量与覆盖度 |
| `precip_forecast` | 540 | 45 站 × 2025 年 12 个月降水预测与留出评估（MAE / RMSE / R²） |

---

## 十一、可扩展方向

- **实时化**：Spark Structured Streaming 接入气象自动站实时流，替换当前批处理层
- **精细化**：接入 1 km 格点数据，用 Spark 做栅格并行计算，输出县级区划
- **模型化**：接入长短期记忆网络（LSTM）做产量预测，Spark MLlib 或 TorchDistributor 训练
- **产量耦合**：融合统计年鉴的历史产量数据，建立气象—产量回归模型，量化气象贡献率
- **交互增强**：增加格点级钻取、时序回放、灾情预警推送

---

*本系统为教学/科研演示用途。生产环境部署需补充鉴权、限流、集群高可用与密钥托管。*
