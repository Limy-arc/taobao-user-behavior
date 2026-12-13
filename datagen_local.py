#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# 本地 Docker 环境版本（由原版 datagen.py 改造，本地仅保留本文件）
# 改动点：
#   1. kafka 地址改成本地 127.0.0.1:9092
#   2. ts 保留 ISO-8601 带 Z 的写法（实测 Flink 1.10 的 json format 按
#      ISO instant 解析 TIMESTAMP(3)，缺 Z 会报 DateTimeParseException: index 19）；
#      时区改为显式 UTC+8 换算，不再依赖运行机器的本地时区
#   3. 新增第二个参数：最多读取多少行，便于先小样本验证链路

import sys
import time
import json
import queue
from kafka import KafkaProducer
from concurrent.futures import ThreadPoolExecutor

servers = ['127.0.0.1:9092', ]
topic = 'user_behavior'
path = 'user_behavior.log'

producer = KafkaProducer(bootstrap_servers=servers, value_serializer=lambda m: json.dumps(m).encode('utf-8'))


def send(line):
    cols = line.strip('\n').split(',')
    ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(cols[4]) + 8 * 3600))
    value = {"user_id": cols[0], "item_id": cols[1], "category_id": cols[2], "behavior": cols[3], "ts": ts}
    producer.send(topic=topic, value=value).get(timeout=10)


if __name__ == "__main__":
    num = 2000
    limit = 0
    skip = 0

    if len(sys.argv) > 1:
        num = int(sys.argv[1])
    if len(sys.argv) > 2:
        limit = int(sys.argv[2])
    if len(sys.argv) > 3:
        skip = int(sys.argv[3])

    class BoundThreadPoolExecutor(ThreadPoolExecutor):

        def __init__(self, *args, **kwargs):
            super(BoundThreadPoolExecutor, self).__init__(*args, **kwargs)
            self._work_queue = queue.Queue(num * 2)

    sent = 0
    seen = 0
    with open(path, 'r', encoding='utf-8') as f:
        pool = BoundThreadPoolExecutor(max_workers=num)
        for arg in f:
            seen += 1
            if seen <= skip:
                continue
            pool.submit(send, arg)
            sent += 1
            if limit and sent >= limit:
                break
        pool.shutdown(wait=True)
    print("submitted lines: %d (skipped %d)" % (sent, skip))
