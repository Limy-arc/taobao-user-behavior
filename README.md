# 淘宝用户行为实时分析（Flink SQL + Kafka + Elasticsearch + Kibana）

只用 Flink SQL 就完成一条实时报表链路：Kafka 里的淘宝用户行为数据，经 Flink 实时聚合后写入 Elasticsearch，最后用 Kibana 出图。

整套环境用 Docker Compose 单机拉起，不依赖任何外部集群。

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
| `用户行为数据实时分析.md` | 原始教程 + 本地 Docker 版运行说明（第 6 章） |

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

| 指标 | 结果索引 | 说明 |
| --- | --- | --- |
| 每小时成交量 | `buy_cnt_per_hour` | `behavior = 'buy'` 按小时滚动窗口计数 |
| 每 10 分钟累计 UV | `cumulative_uv` | 按 10 分钟粒度累计去重用户数 |
| 类目销量排行 | `top_category` | 关联 MySQL 维表得到一级类目，统计销量 |

对应 Kibana 里的三个图表：每小时成交量（柱状图）、累计UV趋势（折线图）、类目销量排行（条形图）。

## 注意事项

**Flink 1.10 不支持 DDL 主键**，`upsert` 实际是追加写，同一类目/时间段会不断产生新文档。
所以重跑作业前先删掉三个索引：

```powershell
foreach ($i in @('buy_cnt_per_hour','cumulative_uv','top_category')) { Invoke-RestMethod -Method Delete "http://localhost:9200/$i" }
```

**结果表都带一个常量列 `event_time`**（`'2017-01-01T00:00:00.000Z'`）。
原始数据没有时间字段，而 Kibana 仪表板默认带时间过滤，索引模式必须指定 `timeFieldName`，否则图表会显示 "No results found"。

Kibana 侧建索引模式、建可视化、建看板时还有几个坑（`indexRefName` + `references`、`panelRefName`、text 字段要用 `.keyword` 等），
详见 `用户行为数据实时分析.md` 第 6 章。

## 数据来源与参考

- 用户行为数据：[阿里云天池 UserBehavior 数据集](https://tianchi.aliyun.com/dataset/dataDetail?dataId=649)
- 商品类目维表、原始教程：[TurboWay/bigdata_analyse](https://github.com/TurboWay/bigdata_analyse/blob/main/UserBehaviorFromTaobao_Stream/)
