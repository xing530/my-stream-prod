#!/usr/bin/python
# coding: utf-8
import json
import math
import random
import threading
import uuid
import logging
from multiprocessing import Pool
import requests
import ujson
import time as tm
from kafka import KafkaProducer
from kafka.errors import KafkaTimeoutError, KafkaError
from pip._internal.cli.cmdoptions import retries
from tqdm import tqdm
from minio import Minio, S3Error
from datetime import timedelta, datetime, time

import pandas as pd
import pymssql
import psycopg2
from psycopg2.extras import RealDictCursor, execute_values
from typing import Optional, List, Dict, Any

pd.set_option('display.max_columns', None)
pd.set_option('display.width', 1000)
pd.set_option('display.max_colwidth', 200)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('spider_amap_weather.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# 参数
log_web_page = ['login', 'home', 'product_list', 'product_detail', 'search', 'payment']
search_list = ['运动套装', '瑜伽服', '背心', '斜挎包', '休闲衫', '运动头带', '发圈', '瑜伽裤', '运动内衣', '冬装', '羽绒']
user_device_change_rate = 0.1

# postgres conf
postgresql_ip = '172.19.2.151'
postgresql_port = 5432
postgresql_user_name = 'root'
postgresql_user_pwd = 'Hjx11266733./'
postgresql_db = 'spider_db'
postgresql_db_schema = 'public'

# sqlserver conf
sqlserver_ip = '172.19.2.151'
sqlserver_port = "1433"
sqlserver_user_name = 'root'
sqlserver_user_pwd = 'Hjx11266733./'
sqlserver_db = 'realtime_v3'
sqlserver_db_schema = 'dbo'
sqlserver_db_jdbc_url = 'jdbc:sqlserver://172.19.2.151:1433'

# minio conf
minio_endpoint = ""
minio_secure = False
minio_access_key = ''
minio_secret_key = ''
bucket_name = ""
folder_prefix = ""

# mysql conf
mysql_ip = 'local'
mysql_port = "3306"
mysql_user_name = 'root'
mysql_user_pwd = ''
mysql_db = 'realtime_v3'

# kafka
kafka_log_topic = 'realtime_v3_logs'
kafka_bootstrap_servers = '172.19.2.151:9092'
kafka_batch_size = 100

minio_client = Minio(
    endpoint=minio_endpoint,
    access_key=minio_access_key,
    secret_key=minio_secret_key,
    secure=minio_secure
)


def generate_china_public_ip():
    """
    生成中国公网IP地址
    基于中国常见的ISP IP段生成真实的公网IP
    """
    # 中国主要ISP的IP地址段（常见的公网IP段）
    china_ip_ranges = [
        # 中国电信
        ('58.16.0.0', '58.63.255.255'),
        ('59.32.0.0', '59.63.255.255'),
        ('60.0.0.0', '60.31.255.255'),
        ('61.128.0.0', '61.191.255.255'),
        ('116.1.0.0', '116.31.255.255'),
        ('117.8.0.0', '117.63.255.255'),
        ('121.0.0.0', '121.63.255.255'),
        ('123.0.0.0', '123.191.255.255'),
        ('171.8.0.0', '171.15.255.255'),
        ('175.0.0.0', '175.31.255.255'),
        ('182.0.0.0', '182.95.255.255'),
        ('183.0.0.0', '183.63.255.255'),
        ('220.160.0.0', '220.191.255.255'),
        ('221.0.0.0', '221.15.255.255'),

        # 中国联通
        ('60.8.0.0', '60.31.255.255'),
        ('60.194.0.0', '60.207.255.255'),
        ('61.52.0.0', '61.55.255.255'),
        ('111.0.0.0', '111.63.255.255'),
        ('112.0.0.0', '112.63.255.255'),
        ('113.0.0.0', '113.31.255.255'),
        ('114.0.0.0', '114.79.255.255'),
        ('115.0.0.0', '115.63.255.255'),
        ('116.112.0.0', '116.127.255.255'),
        ('117.128.0.0', '117.191.255.255'),
        ('118.0.0.0', '118.127.255.255'),
        ('119.0.0.0', '119.63.255.255'),
        ('120.0.0.0', '120.95.255.255'),
        ('124.64.0.0', '124.127.255.255'),
        ('202.99.0.0', '202.99.63.255'),

        # 中国移动
        ('36.128.0.0', '36.159.255.255'),
        ('39.128.0.0', '39.191.255.255'),
        ('111.56.0.0', '111.63.255.255'),
        ('112.64.0.0', '112.95.255.255'),
        ('117.128.0.0', '117.191.255.255'),
        ('120.192.0.0', '120.255.255.255'),
        ('183.192.0.0', '183.255.255.255'),
        ('211.103.0.0', '211.103.127.255'),
        ('218.204.0.0', '218.207.255.255'),
        ('221.176.0.0', '221.183.255.255'),

        # 其他
        ('27.184.0.0', '27.191.255.255'),
        ('42.48.0.0', '42.63.255.255'),
        ('49.64.0.0', '49.95.255.255'),
        ('106.0.0.0', '106.63.255.255'),
        ('110.0.0.0', '110.63.255.255'),
        ('122.0.0.0', '122.63.255.255'),
        ('125.0.0.0', '125.63.255.255'),
        ('139.0.0.0', '139.31.255.255'),
        ('140.0.0.0', '140.31.255.255'),
        ('144.0.0.0', '144.31.255.255'),
        ('150.0.0.0', '150.31.255.255'),
        ('153.0.0.0', '153.31.255.255'),
        ('159.226.0.0', '159.226.255.255'),
        ('180.0.0.0', '180.95.255.255'),
        ('202.38.0.0', '202.38.255.255'),
        ('210.25.0.0', '210.47.255.255'),
        ('222.128.0.0', '222.191.255.255')
    ]

    # 随机选择一个IP段
    start_ip, end_ip = random.choice(china_ip_ranges)

    # 将IP地址转换为整数
    def ip_to_int(ip):
        parts = ip.split('.')
        return (int(parts[0]) << 24) + (int(parts[1]) << 16) + (int(parts[2]) << 8) + int(parts[3])

    # 将整数转换为IP地址
    def int_to_ip(ip_int):
        return '.'.join([
            str((ip_int >> 24) & 0xFF),
            str((ip_int >> 16) & 0xFF),
            str((ip_int >> 8) & 0xFF),
            str(ip_int & 0xFF)
        ])

    start_int = ip_to_int(start_ip)
    end_int = ip_to_int(end_ip)

    # 生成该范围内的随机IP
    random_ip_int = random.randint(start_int, end_int)
    return int_to_ip(random_ip_int)

def is_private_ip(ip):
    """判断是否为内网IP"""
    if ip.startswith('10.') or ip.startswith('192.168.') or ip.startswith('127.'):
        return True
    if ip.startswith('172.'):
        second_octet = int(ip.split('.')[1])
        if 16 <= second_octet <= 31:
            return True
    return False

def get_public_ip_if_needed(original_ip):
    """如果是内网IP，则替换为公网IP"""
    if is_private_ip(original_ip):
        return generate_china_public_ip()
    return original_ip


def process_thread_func(v_func_dict_list, v_type, v_process_cnt=1, v_thread_max=21):
    """
        批量线程执行方法
        :param v_func_dict_list:
        :param v_thread_max:
        :param v_func_list_dict 传入方法list、参数集合 exp:[{'func_name':'arg1_name,arg2_name'},{'func_name1':'arg1_name,arg2_name'}]
        :param v_type 线程 thread 进程 process
        :param v_process_cnt 进程数 v_thread_max 线程数
    """
    thread_list = []
    # 设置最大线程数
    thread_max = v_thread_max
    if v_func_dict_list and v_type == 'thread':
        for i in v_func_dict_list:
            func_name = i['func_name']
            func_args = i['func_args']
            t = threading.Thread(target=func_name, name=i, args=(func_args))
            t.start()
            thread_list.append(t)
            logger.info('线程方法 {} 已运行'.format(func_name.__name__))
            if threading.active_count() == thread_max:
                for j in thread_list:
                    j.join()
                thread_list = []
        for j in thread_list:
            j.join()
        logger.info('所有线程方法执行结束')

    elif v_func_dict_list and v_type == 'process':
        pool = Pool(processes=v_process_cnt)
        for i in v_func_dict_list:
            try:
                func_name = i['func_name']
                func_args = i['func_args']
                pool.apply_async(func=func_name, args=func_args)
                logger.info('进程方法 {} 已运行'.format(func_name.__name__))
            except Exception as e:
                logger.info('进程报错:', e)
        pool.close()
        pool.join()
        logger.info('所有进程方法执行结束')


def write_orders_to_sqlserver(order_list):
    """批量写入订单数据到SQL Server数据库"""
    conn = None
    try:
        # 建立数据库连接
        conn = pymssql.connect(
            server=sqlserver_ip,
            port=sqlserver_port,
            user=sqlserver_user_name,
            password=sqlserver_user_pwd,
            database=sqlserver_db
        )

        with conn.cursor() as cursor:
            # 创建插入SQL（使用参数化查询防止SQL注入）
            # noinspection SqlResolve
            insert_sql = """
            INSERT INTO oms_order_dtl (
                order_id, user_id, user_name, phone_number, product_link, 
                product_id, color, size, item_id, material, sale_num, 
                sale_amount, total_amount, product_name, is_online_sales, 
                shipping_address, recommendations_product_ids, ds, ts
            ) VALUES (
                %s, %s, %s, %s, %s, 
                %s, %s, %s, %s, %s, %s, 
                %s, %s, %s, %s, %s, 
                %s, %s, %s
            )
            """

            # 准备批量数据（所有字段转换为字符串）
            data = []
            for order in order_list:
                # 处理recommendations_product_ids字段
                rec_ids = order["recommendations_product_ids"]
                if isinstance(rec_ids, list):
                    rec_ids = ','.join(rec_ids)

                # 处理布尔值字段
                is_online = "1" if order["is_online_sales"] else "0"

                row = (
                    str(order["order_id"]),
                    str(order["user_id"]),
                    str(order["user_name"]),
                    str(order["phone_number"]),
                    str(order["product_link"])[:255],  # 截断超长字符串
                    str(order["product_id"]),
                    str(order["color"]),
                    str(order["size"]),
                    str(order["item_id"]),
                    str(order["material"]),
                    str(order["sale_num"]),
                    str(order["sale_amount"]),
                    str(order["total_amount"]),
                    str(order["product_name"])[:255],
                    is_online,
                    str(order["shipping_address"])[:255],
                    str(rec_ids)[:1000],
                    str(order["ds"]),
                    str(int(order["ts"]))
                )
                data.append(row)

            # 执行批量插入
            cursor.executemany(insert_sql, data)
            conn.commit()

            print(f"成功插入 {len(order_list)} 条订单记录")

    except Exception as ee:
        print(f"写入数据库时发生错误: {ee}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()


def generate_random_list(original_list, min_length=1, max_length=None):
    if max_length is None:
        max_length = len(original_list)
    length = random.randint(min_length, max(max_length, min_length))
    return random.sample(original_list, k=length)


def get_postgres_data(
        host: str = postgresql_ip,
        port: int = postgresql_port,
        dbname: str = postgresql_db,
        user: str = postgresql_user_name,
        password: str = postgresql_user_pwd,
        query: Optional[str] = None,
        return_df: bool = True
) -> pd.DataFrame | List[Dict[str, Any]]:
    conn = psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password
    )

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(query)
            results = cursor.fetchall()

            if return_df:
                return pd.DataFrame(results)
            else:
                return results

    except Exception as ae:
        print(f"查询数据库时发生错误: {ae}")
        raise
    finally:
        if conn is not None:
            conn.close()


def generate_uuid_order_id():
    return uuid.uuid4().hex


def collect_minio_user_device_2postgresql():
    all_records = []  # 存储所有解析后的记录
    total_bytes_processed = 0  # 已处理的字节数
    total_file_size = 0  # 所有文件的总大小

    try:
        if not minio_client.bucket_exists(bucket_name=bucket_name):
            logger.error(f"bucket {bucket_name} don't exists ! ")
            return

        # 计算所有文件的总大小，用于进度计算
        objects = list(minio_client.list_objects(bucket_name, recursive=True))
        for obj in objects:
            total_file_size += obj.size

        # 处理每个文件
        with tqdm(total=total_file_size, desc="读取数据", unit="B", unit_scale=True) as pbar:
            for obj in objects:
                file_name = obj.object_name
                file_size = obj.size
                logger.info(f"scan file: {file_name}, size: {file_size / (1024 * 1024):.2f} MB")

                response = minio_client.get_object(bucket_name, file_name)
                temp_buffer = ""

                # 逐块读取文件内容
                for chunk in response.stream(8192):
                    chunk_size = len(chunk)
                    total_bytes_processed += chunk_size
                    pbar.update(chunk_size)

                    temp_buffer += chunk.decode('utf-8', errors='ignore')

                    # 按行处理数据
                    while '\n' in temp_buffer:
                        line, temp_buffer = temp_buffer.split('\n', 1)
                        try:
                            res_json = ujson.loads(line.strip())
                            res = {
                                "brand": res_json['brand'],
                                "plat": res_json['plat'],
                                "platv": res_json['platv'],

                                "softv": res_json['softv'],
                                "uname": res_json['uname'],
                                "userkey": res_json['userkey'],
                                "datatype": res_json['datatype'],
                                "device": res_json['device'],
                                "ip": res_json['ip'],
                                "net": res_json['net'],
                                "opa": res_json['opa']
                            }
                            all_records.append(res)
                        except Exception as e:
                            logger.warning(f"解析行数据失败: {e}, 行内容: {line[:100]}...")

                response.close()
                response.release_conn()

                logger.info(f"文件处理完成: {file_name}")

        total_records = len(all_records)
        logger.info(f"共解析 {total_records} 条记录")

        if total_records == 0:
            logger.info("没有数据需要写入数据库")
            return

        # batch insert pg
        batch_size = 1000  # 每批插入的记录数
        total_batches = (total_records + batch_size - 1) // batch_size
        inserted_count = 0

        start_time = tm.time()

        with psycopg2.connect(
                host=postgresql_ip,
                port=postgresql_port,
                dbname=postgresql_db,
                user=postgresql_user_name,
                password=postgresql_user_pwd
        ) as conn:
            with conn.cursor() as cursor:

                # 使用tqdm显示插入进度
                with tqdm(total=total_batches, desc="写入数据库", unit="批") as pbar:
                    for i in range(0, total_records, batch_size):
                        batch = all_records[i:i + batch_size]

                        # 准备批量插入的数据
                        values = [(
                            r['brand'],
                            r['plat'],
                            r['platv'],
                            r['softv'],
                            r['uname'],
                            r['userkey'],
                            r['datatype'],
                            r['device'],
                            r['ip'],
                            r['net'],
                            r['opa']
                        ) for r in batch]

                        # 批量插入
                        # noinspection SqlResolve
                        insert_sql = """
                        INSERT INTO spider_db.public.user_device_base (
                            brand, plat, platv, softv, uname, userkey, datatype, device, ip, net, opa
                        ) VALUES %s
                        """

                        # 使用psycopg2的execute_values进行批量插入
                        from psycopg2.extras import execute_values
                        execute_values(cursor, insert_sql, values)

                        inserted_count += len(batch)

                        # 更新进度条
                        pbar.update(1)

                        # 每1%更新一次进度条显示
                        progress_percentage = (inserted_count / total_records) * 100
                        if progress_percentage % 1 <= (len(batch) / total_records) * 100:
                            pbar.set_postfix({"进度": f"{progress_percentage:.1f}%"})

                conn.commit()

        end_time = tm.time()
        duration = end_time - start_time

        # 输出汇总结果
        logger.info("===== 汇总结果 =====")
        logger.info(f"总耗时: {duration:.2f} 秒")
        logger.info(f"总处理文件数: {len(objects)}")
        logger.info(f"总插入记录数: {inserted_count}")
        logger.info(f"平均插入速度: {inserted_count / duration:.2f} 条/秒")
        logger.info("===================")

        push_msg = {
            "platform": 'Data Spy',
            "context": 'collect_minio_user_device_2postgresql',
            "total_time": str(f'{duration:.2f}'),
            "success_count": inserted_count,
            "fail_count": 0,
        }

        push_feishu_msg(push_msg)
        logger.info("push Message To Lark Suc ...")

    except S3Error as e:
        logger.error(f"MinIO错误: {e}")
    except Exception as e:
        logger.error(f"发生未知错误: {e}")


def push_feishu_msg(msg) -> None:
    """
    推送消息到飞书
    """

    feishu_url = ''
    try:
        # 发送POST请求
        response = requests.post(
            url=feishu_url,
            headers={"Content-Type": "application/json"},
            data=json.dumps(msg),
            timeout=10
        )

        print(f"Response status code: {response.status_code}")
        if response.text:
            print(f"Response content: {response.text}")

    except Exception as e:
        print(f"Error sending message: {str(e)}")
        import traceback
        traceback.print_exc()


def generate_random_in_range(low, high, data_type='float', precision=None):
    """
    生成指定区间的随机数

    参数:
    low (int/float): 区间下限
    high (int/float): 区间上限
    data_type (str): 数据类型，'int' 或 'float' (默认)
    precision (int): 浮点数精度（小数位数），仅当 data_type='float' 时有效

    返回:
    int/float: 指定区间内的随机数
    """
    # 验证输入
    # 自动交换上下限
    if low > high:
        low, high = high, low

    if not isinstance(low, (int, float)) or not isinstance(high, (int, float)):
        raise ValueError("low 和 high 必须是数字类型 (int 或 float)")

    # 根据数据类型生成随机数
    if data_type == 'int':
        # 整数类型
        return random.randint(math.ceil(low), math.floor(high))
    elif data_type == 'float':
        result = random.uniform(low, high)
        # 处理精度
        if precision is not None and precision >= 0:
            result = round(result, precision)

        return result
    else:
        raise ValueError("data_type 必须是 'int' 或 'float'")


def generate_custom_timestamps(start_date: str, end_date: str, n: int) -> List[datetime]:
    """
    生成指定日期范围内的随机时间戳

    参数:
    start_date: 开始日期，格式 'YYYYMMDD'
    end_date: 结束日期，格式 'YYYYMMDD'
    n: 需要生成的时间戳数量
    """
    # 解析日期范围
    start_dt = datetime.strptime(start_date, "%Y%m%d")
    end_dt = datetime.strptime(end_date, "%Y%m%d")

    # 确保结束日期包含全天
    end_dt = datetime.combine(end_dt.date(), time(23, 59, 59))

    # 计算总时间范围（秒）
    total_seconds = int((end_dt - start_dt).total_seconds())

    timestamps = []
    for _ in range(n):
        # 在时间范围内随机选择一个时间点
        random_seconds = random.randint(0, total_seconds)
        random_timestamp = start_dt + timedelta(seconds=random_seconds)
        timestamps.append(random_timestamp)

    # 按时间排序
    timestamps.sort()
    return timestamps


def sink_dict_2postgresql(sink_data=None, table_schema='public', table_name='', sink_fields=None):
    conn = None
    if not sink_data:
        raise ValueError("sink_data 不能为空")
    if not table_name:
        raise ValueError("table_name 不能为空")

    pg_origin_query_sql = f"""
        select
            column_name,
            data_type,
            character_maximum_length,
            is_nullable,
            column_default
        from information_schema.columns
        where table_schema = '{table_schema}' and table_name = '{table_name}';
    """
    origin_message_data = get_postgres_data(query=pg_origin_query_sql, return_df=False)
    table_columns = [i['column_name'] for i in origin_message_data]
    if not sink_fields:
        sink_fields = list(sink_data[0].keys())
    invalid_fields = [f for f in sink_fields if f not in table_columns]
    if invalid_fields:
        raise ValueError(f"字段 {invalid_fields} 不存在于表 {table_schema}.{table_name} 中")
    insert_values = []
    for item in sink_data:
        row = []
        for field in sink_fields:
            # 处理JSON类型字段
            if field == 'log' and isinstance(item.get(field), dict):
                row.append(json.dumps(item[field]))
            else:
                row.append(item.get(field))
        insert_values.append(tuple(row))
    columns_str = ', '.join(sink_fields)
    placeholders = ', '.join(['%s'] * len(sink_fields))
    insert_sql = f"""
        INSERT INTO {table_schema}.{table_name} ({columns_str})
        VALUES %s
    """
    try:
        conn = psycopg2.connect(
            host=postgresql_ip,
            port=postgresql_port,
            dbname=postgresql_db,
            user=postgresql_user_name,
            password=postgresql_user_pwd
        )

        with conn.cursor() as cursor:
            # 使用execute_values进行批量插入
            execute_values(cursor, insert_sql, insert_values)
            conn.commit()

        logger.info(f"成功插入 {len(sink_data)} 条记录到 {table_schema}.{table_name}")
    except Exception as e:
        logger.info(f"插入失败: {e}")
        raise
    finally:
        if conn:
            conn.close()


def sink_dict_data_2kafka(sink_topic='', sink_data=None):

    if not sink_topic:
        raise ValueError("必须指定目标Kafka主题（sink_topic）")
    if not sink_data or len(sink_data) == 0:
        logger.info("待发送数据为空，无需执行发送")
        return

    try:
        producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
            retries=3,  # 失败重试
            batch_size=kafka_batch_size,  # 批量大小
            linger_ms=3,  # 延迟发送（聚合批量）
            acks='all',
            max_block_ms=60000  # 发送阻塞超时时间
        )
    except Exception as e:
        logger.error(f"Kafka生产者初始化失败: {str(e)}")
        raise

    try:
        success_count = 0
        fail_count = 0
        # 逐条发送（或批量异步发送）
        for idx, data in enumerate(sink_data):
            try:
                # 异步发送并获取Future对象
                future = producer.send(
                    topic=sink_topic,
                    value=data  # 自动序列化为JSON
                )
                # 同步等待发送结果（如需异步可去掉get()）
                record_metadata = future.get(timeout=10)
                success_count += 1
                # logger.info(
                #     f"数据发送成功 - 主题: {record_metadata.topic}, "
                #     f"分区: {record_metadata.partition}, "
                #     f"偏移量: {record_metadata.offset}"
                # )
            except KafkaTimeoutError:
                fail_count += 1
                logger.warning(f"数据发送超时（索引: {idx}）: {data}")
            except KafkaError as e:
                fail_count += 1
                logger.error(f"Kafka发送失败（索引: {idx}）: {str(e)}, 数据: {data}")
            except Exception as e:
                fail_count += 1
                logger.error(f"未知错误（索引: {idx}）: {str(e)}, 数据: {data}")

        # 确保所有数据被发送
        producer.flush()
        logger.info(
            f"Kafka发送完成 - 总条数: {len(sink_data)}, "
            f"成功: {success_count}, 失败: {fail_count}"
        )

    finally:
        # 关闭生产者
        producer.close()
    pass


def business_mock_data_custom_date(start_date: str, end_date: str, data_model='batch'):
    """
    生成指定日期范围内的模拟数据

    参数:
    start_date: 开始日期，格式 'YYYYMMDD'
    end_date: 结束日期，格式 'YYYYMMDD'
    data_model: 数据模式，'batch' 或 'stream'
    """
    order_list = []
    all_logs_list = []

    # 查询基础数据
    # noinspection SqlResolve
    query_sql = """
        select  id, 
                product_link, 
                sale_amount, 
                product_desc, 
                product_id, 
                item_id, 
                material, 
                is_online_sales, 
                color_list, 
                size_list, 
                comments, 
                recommendations_product_id, 
                ts 
        from spider_db.public.spider_lululemon_jd_product_dtl 
        where product_id is not null 
        order by random() 
        limit (floor(random() * (110-80)) + 80);
    """

    # noinspection SqlResolve
    query_pg_device = """
        select brand, plat, platv, softv, uname, userkey, device, ip, net, opa
        from spider_db.public.user_device_base
        order by random()
        limit (floor(random() * (110-80)) + 500);
    """

    # noinspection SqlResolve
    user_query_sql = """
        select user_id,
               uname,
               phone_num,
               address
        from spider_db.public.user_info_base;
    """

    user_info_data = get_postgres_data(query=user_query_sql, return_df=False)
    selected_users = random.choices(user_info_data, k=min(30, len(user_info_data))) if user_info_data else []

    pg_device_data = get_postgres_data(query=query_pg_device, return_df=False)
    lst = get_postgres_data(query=query_sql, return_df=False)
    lens = len(lst)

    # 生成指定日期范围内的时间戳
    timestamps = generate_custom_timestamps(start_date, end_date, lens)

    # 统计日期分布
    date_stats = {}
    for ts in timestamps:
        date_str = ts.strftime('%Y-%m-%d')
        date_stats[date_str] = date_stats.get(date_str, 0) + 1

    print(f"📊 数据日期分布 ({start_date} 到 {end_date}):")
    for date, count in sorted(date_stats.items()):
        print(f"  {date}: {count} 条数据")

    order_list = []

    if data_model == 'batch':
        for i, item in enumerate(lst):
            user = random.choice(selected_users) if selected_users else {
                "user_id": "default_user",
                "uname": "匿名用户",
                "phone_num": "00000000000",
                "address": "未知地址"
            }

            color_list = item['color_list']
            if color_list is not None and len(color_list) > 0:
                color = random.choices(color_list)[0]
            else:
                color = '/'

            size_list = item['size_list']
            if size_list is not None and len(size_list) > 0:
                size = random.choices(size_list)[0]
            else:
                size = '均码'

            product_link = item['product_link']
            product_id = item['product_id']
            item_id = item['item_id']
            material = item['material']
            sale_amount = item.get("sale_amount")
            product_name = item['product_desc']
            is_online_sales = item['is_online_sales']
            recommendations_product_ids = item['recommendations_product_id']

            # 使用生成的时间戳
            timestamp = timestamps[i]
            ts_seconds = int(timestamp.timestamp())  # 秒级时间戳
            sale_num = generate_random_in_range(1, 9, data_type="int")

            order_info = {
                "order_id": generate_uuid_order_id(),
                "user_id": user["user_id"],
                "user_name": user["uname"],
                "phone_number": user["phone_num"],
                "product_link": product_link,
                "product_id": product_id,
                "color": color,
                "size": size,
                "item_id": item_id,
                "material": material,
                "sale_num": sale_num,
                "sale_amount": sale_amount,
                "total_amount": sale_num * sale_amount,
                "product_name": product_name,
                "is_online_sales": is_online_sales,
                "shipping_address": user["address"],
                "recommendations_product_ids": recommendations_product_ids,
                "ds": timestamp.strftime('%Y-%m-%d'),
                "ts": ts_seconds,
            }
            order_list.append(order_info)

            device_info_main = random.choice(pg_device_data) if pg_device_data else {
                'brand': 'Unknown',
                'plat': 'Unknown',
                'platv': 'Unknown',
                'softv': 'Unknown',
                'uname': 'Unknown',
                'userkey': 'Unknown',
                'device': 'Unknown',
                'ip': '0.0.0.0',
                'net': 'Unknown',
                'opa': 'Unknown'
            }

            use_variation = random.random() < user_device_change_rate
            log_count = random.randint(2, 6)
            required_logs = ['payment']
            other_logs = random.choices(
                [log for log in log_web_page if log != 'payment'],
                k=log_count - 1
            )
            log_types = required_logs + other_logs
            random.shuffle(log_types)

            # 日志时间戳基于订单时间戳
            log_timestamps = sorted(
                [ts_seconds - random.randint(1, 3600) for _ in range(log_count)],
                reverse=True
            )

            for j in range(log_count):
                if use_variation and random.random() < 0.1:
                    device_info = random.choice(pg_device_data) if pg_device_data else device_info_main
                else:
                    device_info = device_info_main

                public_ip = get_public_ip_if_needed(device_info['ip'])

                log_entry = {
                    'log_id': generate_uuid_order_id(),
                    'device': {
                        'brand': device_info['brand'],
                        'plat': device_info['plat'],
                        'platv': device_info['platv'],
                        'softv': device_info['softv'],
                        'uname': device_info['uname'],
                        'userkey': device_info['userkey'],
                        'device': device_info['device']
                    },
                    'gis': {
                        'ip': public_ip
                    },
                    'network': {
                        'net': device_info['net']
                    },
                    'opa': device_info['opa'],
                    'log_type': log_types[j],
                    'ts': log_timestamps[j],  # 秒级时间戳
                    'product_id': product_id,
                    'order_id': order_info['order_id'],
                    'user_id': order_info['user_id']
                }
                all_logs_list.append(log_entry)

        # 写入数据
        write_orders_to_sqlserver(order_list)

        # 处理搜索日志的关键词
        for log in all_logs_list:
            if log['log_type'] == 'search':
                log['keywords'] = generate_random_list(search_list)

        # 写入PostgreSQL
        transformed_data = []
        sink_fields = ['log_id', 'log']
        for item in all_logs_list:
            log_id = item['log_id']
            data = {
                'log_id': log_id,
                'log': item
            }
            transformed_data.append(data)
        sink_dict_2postgresql(sink_data=transformed_data, table_name='logs_user_info_message', sink_fields=sink_fields)

        # 写入Kafka
        sink_dict_data_2kafka(sink_topic=kafka_log_topic, sink_data=all_logs_list)

        print(f"✅ 成功生成 {len(order_list)} 条订单和 {len(all_logs_list)} 条日志数据")
        print(f"📅 时间范围: {start_date} 到 {end_date}")

    elif data_model == 'stream':
        print("⚠️ Stream模式暂不支持自定义日期范围，将使用当前时间")
        # 这里可以添加stream模式的实现
        pass


def generate_data_for_multiple_days(date_list: List[str], data_model='batch'):
    """
    为多个指定日期生成数据

    参数:
    date_list: 日期列表，每个日期格式为 'YYYYMMDD'
    data_model: 数据模式
    """
    for single_date in date_list:
        print(f"🎯 为日期 {single_date} 生成数据...")
        # 对于单一天，开始和结束日期相同
        business_mock_data_custom_date(single_date, single_date, data_model)
        print("")  # 空行分隔


def generate_data_for_date_range(start_date: str, end_date: str, data_model='batch'):
    """
    为日期范围生成数据

    参数:
    start_date: 开始日期，格式 'YYYYMMDD'
    end_date: 结束日期，格式 'YYYYMMDD'
    data_model: 数据模式
    """
    print(f"🎯 为日期范围 {start_date} 到 {end_date} 生成数据...")
    business_mock_data_custom_date(start_date, end_date, data_model)


def main():
    """
    主函数 - 提供多种数据生成方式

    使用说明:
    取消注释其中一种方式来生成数据
    """

    # 方式1: 生成单一天的数据
    generate_data_for_date_range('20241106', '20241106', 'batch')

    # 方式2: 生成日期范围的数据（数据会均匀分布在范围内）
    # generate_data_for_date_range('20241101', '20241107', 'batch')

    # # 方式3: 生成多个指定日期的数据（每个日期独立生成一批数据）
    # date_list = [
    #     '20251101',
    #     '20251102',
    #     '20251103',
    #     '20251104',
    #     '20251105',
    #     '20251106',
    #     '20251107'
    # ]
    # generate_data_for_multiple_days(date_list, 'batch')

    # 方式4: 生成最近N天的数据
    # recent_days = 7
    # end_date = datetime.now().strftime('%Y%m%d')
    # start_date = (datetime.now() - timedelta(days=recent_days-1)).strftime('%Y%m%d')
    # generate_data_for_date_range(start_date, end_date, 'batch')


if __name__ == '__main__':
    main()