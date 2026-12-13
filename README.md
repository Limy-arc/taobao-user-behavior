# 淘宝用户行为实时分析（Flink SQL + Kafka + Elasticsearch + Kibana）

只用 Flink SQL 完成一条完整的实时报表链路：Kafka 中的淘宝用户行为数据经 Flink 滚动窗口实时聚合，写入 Elasticsearch，再由 Kibana 渲染成三张图表 —— 每小时成交量、每 10 分钟累计 UV、商品类目销量排行。

整套环境基于 Docker Compose 单机运行，包含 ZooKeeper、Kafka、MySQL（类目维表）、Elasticsearch、Kibana 与 Flink（jobmanager + taskmanager）共 7 个容器，克隆后按 README 三步即可跑通。

```
user_behavior.log
      │  datagen_local.py（并发写入）
      ▼
   Kafka: user_behavior
      │  Flink SQL（3 个流作业）
      ├──▶ buy_cnt_per_hour   每小时成交量
      ├──▶ cumulative_uv      每 10 分钟累计 UV
      └──▶ top_category       类目销量排行（关联 MySQL 维表）
      ▼
 Elasticsearch 7.6.2 ──▶ Kibana 7.6.2 看板
```

## 技术栈

| 组件 | 版本 | 说明 |
| --- | --- | --- |
| Flink | 1.10.2 (scala 2.11) | SQL 作业，jobmanager + taskmanager |
| Kafka | 2.8.1 | 数据源，topic：`user_behavior` |
| ZooKeeper | 3.8 | Kafka 依赖 |
| MySQL | 5.7 | 商品类目维表，`category.sql` 自动初始化 |
| Elasticsearch | 7.6.2 | 结果存储 |
| Kibana | 7.6.2 | 可视化看板 |

## 目录结构

| 文件 | 说明 |
| --- | --- |
| `docker-compose.yml` | 编排 zookeeper / kafka / mysql / elasticsearch / kibana / flink |
| `Dockerfile.flink` | 基于 flink:1.10.2-scala_2.11，把 `jars/` 里的连接器打进镜像 |
| `jars/` | kafka、json、es7、jdbc、mysql 连接器 jar |
| `category.sql` | 商品类目维表，MySQL 容器首次启动时自动导入 `flink` 库 |
| `datagen_local.py` | 读取 `user_behavior.log` 并发写入 Kafka |
| `flink-user_behavior-local.sql` | 本地版 Flink SQL：建表 + 3 个指标作业 |
| `start-jobs.ps1` | 一键提交 3 个作业（容器重启后恢复用） |

## 快速开始

前置条件：WSL2 + Docker（Linux 容器）、Python 3 与 `kafka-python`。

```bash
pip install kafka-python
```

**1. 准备数据**

下载淘宝用户行为数据集（见下方"数据来源"），把数据文件重命名为 `user_behavior.log` 放在项目根目录。
该文件约 350MB，已在 `.gitignore` 中排除。

**2. 启动中间件与 Flink**

```bash
docker compose up -d
```

首次启动会用 `Dockerfile.flink` 构建 Flink 镜像，并自动导入 `category.sql` 到 MySQL。
启动后应有 7 个容器：zookeeper、kafka、mysql、elasticsearch、kibana、jobmanager、taskmanager。

**3. 灌数据到 Kafka**

```bash
python datagen_local.py 5000          # 5000 并发，全量写入
python datagen_local.py 100 5000      # 并发 100，只写 5000 行（小样本验证）
```

**4. 提交 Flink 作业**

```powershell
powershell -ExecutionPolicy Bypass -File .\start-jobs.ps1
```

脚本会检查容器、避免重复提交，并在提交后确认 3 个作业都是 RUNNING。

**5. 打开看板**

| 入口 | 地址 |
| --- | --- |
| Flink Web UI | http://localhost:8081 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |

## 三个实时指标

| 指标 | 结果索引 | 计算方式 |
| --- | --- | --- |
| 每小时成交量 | `buy_cnt_per_hour` | `behavior = 'buy'`，按小时滚动窗口计数 |
| 每 10 分钟累计 UV | `cumulative_uv` | 按 10 分钟粒度累计去重用户数 |
| 类目销量排行 | `top_category` | 关联 MySQL 维表得到一级类目，统计各类目销量 |

实测用 100 万条 Kafka 数据跑完，三个索引分别为 7 / 44 / 9 条结果，Kibana 对应三张图：每小时成交量（柱状图）、累计UV趋势（折线图）、类目销量排行（条形图）。

## 相对原始教程的改动

原始教程是「多台机器 + 固定 IP」的部署方式，本项目改成单机 Docker，改动如下：

### 部署与连接

| 改动 | 原因 |
| --- | --- |
| 7 个组件全部放进 `docker-compose.yml`，不再手装 | 一条命令拉起，环境可复现 |
| 连接地址改为容器网络名：`kafka:29092`、`elasticsearch:9200`、`mysql:3306` | 容器之间通过服务名互通，不依赖宿主机 IP |
| Kafka 双监听器：容器内 `kafka:29092`、宿主机 `127.0.0.1:9092` | 生成器在宿主机跑，Flink 在容器内跑，两边都能连 |

### Flink SQL

| 改动 | 原因 |
| --- | --- |
| MySQL 驱动类改为 `com.mysql.cj.jdbc.Driver` | 使用 mysql-connector-java 8.0.11 |
| 开启 `table.exec.state.ttl = '1h'` | 无界聚合的状态默认一直保留，加 TTL 避免状态无限增长 |
| 维表 lookup 缓存上限 5000 → 10000 | 维表实际 5009 行，原值会把最后 9 行刷掉 |
| **三个结果表都增加常量列 `event_time`** | 见「注意事项」，没有它 Kibana 图表会全部显示 No results found |

### 数据生成器

`datagen_local.py` 在原版基础上改了三处：

| 改动 | 原因 |
| --- | --- |
| Kafka 地址改为 `127.0.0.1:9092` | 在宿主机运行 |
| `ts` 保留 `2017-01-01T00:00:00Z` 这种带 `Z` 的 ISO 写法，时区按 UTC+8 显式换算 | Flink 1.10 的 json format 按 ISO instant 解析 `TIMESTAMP(3)`，缺 `Z` 会报 `DateTimeParseException: index 19`；显式换算也不依赖运行机器的本地时区 |
| 支持第二个/第三个参数：最多读取行数、跳过行数 | 便于先小样本验证链路 |

### 运维与可视化

| 改动 | 原因 |
| --- | --- |
| 新增 `start-jobs.ps1` | Flink 作业不持久化，容器重启后需要重新提交；脚本做了容器检查、防重复提交、提交后校验 |
| Kibana 的索引模式、可视化、看板改为用 Saved Objects API 创建 | 避免手工在 UI 里点，格式要点见「注意事项」 |
| 看板保存默认时间范围为 2017 全年 | 数据是 2017 年的，直接打开看板即可看到图，无需手调时间 |

原教程里未修改的 `datagen.py`、`flink-user_behavior.sql` 已被移除，仓库里只保留实际使用的本地版文件。

## 注意事项

**Flink 1.10 不支持 DDL 主键**，`upsert` 实际是追加写，同一类目/时间段会不断产生新文档。所以重跑作业前先删掉三个索引：

```powershell
foreach ($i in @('buy_cnt_per_hour','cumulative_uv','top_category')) { Invoke-RestMethod -Method Delete "http://localhost:9200/$i" }
```

源表配了 `earliest-offset`，Kafka 里的数据会从头重放，删索引后重跑即可得到干净结果。

**结果表都带一个常量列 `event_time`**（`'2017-01-01T00:00:00.000Z'`）。
原始数据没有时间字段，而 Kibana 仪表板默认带时间过滤，索引模式必须指定 `timeFieldName`，否则图表会显示 "No results found"。
该字段由 Flink 写入，ES 动态映射自动识别为 `date`，所以重跑作业、重建索引后看板依然正常。

Kibana 侧手工建对象时容易踩的几个坑：

- `cumulative_uv.time_str`、`top_category.category_name` 会被动态映射成 text，聚合/排序要用 `.keyword` 子字段
- 用 API 建可视化时，`searchSourceJSON` 必须用 `indexRefName`，并在 saved object 顶层写 `references` 关联索引模式
- 看板的 `panelsJSON` 里每个面板要用 `panelRefName`，同时看板顶层要有 `references` 数组，否则面板加载不到可视化、显示空白
- 索引模式的 `fields` 需包含 `scripted` / `count` 属性（从 `/api/index_patterns/_fields_for_wildcard` 取到字段后要补齐）
- 面板上的 "not yet accessible" 是无障碍标签；柱状图/折线图用 SVG（`rect`/`path`）渲染、`canvas` 为 0 也属正常，都不能作为"没渲染"的判断依据

## 数据来源与参考

- 用户行为数据：[阿里云天池 UserBehavior 数据集](https://tianchi.aliyun.com/dataset/dataDetail?dataId=649)
- 商品类目维表、原始教程：[TurboWay/bigdata_analyse](https://github.com/TurboWay/bigdata_analyse/blob/main/UserBehaviorFromTaobao_Stream/)
