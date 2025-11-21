# AWS IoT SiteWise Edge → Cloud データ送信方式（詳細版）

## 概要

このドキュメントでは、AWS IoT SiteWise EdgeからAWS Cloudへのデータ送信方式を、プロトコルレベル（HTTPS/MQTT）ではなく、**具体的なAWSサービス、SDK、クライアントライブラリ、APIレベル**で詳しく解説します。

---

## データ送信ルート一覧

| ルート | 送信元 | SDK/クライアント | API/メソッド | 送信先サービス | 用途 |
|--------|--------|----------------|------------|------------|------|
| **1** | SiteWise Publisher | SiteWise API SDK | BatchPutAssetPropertyValue | AWS IoT SiteWise | 産業データの標準的な送信（推奨） |
| **2** | Stream Manager | StreamManagerClient | 各種Config | IoT Analytics, Kinesis, SiteWise, S3 | 汎用的なストリーム処理 |
| **3** | Firehose Component | Firehose SDK | PutRecord/PutRecordBatch | Amazon Data Firehose | 大容量データレイク構築 |
| **4** | Custom Component | IoT Core SDK | MQTT Publish → Rules | IoT Core → 各種サービス | ルールベースルーティング |
| **5** | Lambda/Custom | AWS SDK (Boto3等) | 任意のAPI | 任意のAWSサービス | 完全カスタマイズ |
| **6** | Built-in Components | 各種SDK | 専用API | CloudWatch, SNS等 | 特定サービス統合 |

---

## ルート1: IoT SiteWise Publisher（推奨・デフォルト）

### アーキテクチャ
```
[SiteWise Edge コンポーネント] 
  → [aws.iot.SiteWiseEdgePublisher] 
    → [SiteWise API SDK] 
      → BatchPutAssetPropertyValue API 
        → [AWS IoT SiteWise]
```

### コンポーネント詳細

**コンポーネントID**: `aws.iot.SiteWiseEdgePublisher`

**使用SDK/ライブラリ**:
- AWS IoT SiteWise API SDK
- 内部でHTTPS/TLS 1.2+を使用

**API呼び出し**:
```
BatchPutAssetPropertyValue
```

**エンドポイント例**:
```
https://iotsitewise.[region].amazonaws.com
```

### データ形式

**入力データ（TQV形式）**:
```json
{
  "entries": [
    {
      "entryId": "unique-entry-id",
      "assetId": "asset-uuid",
      "propertyId": "property-uuid",
      "propertyAlias": "/company/windfarm/turbine1/temperature",
      "propertyValues": [
        {
          "value": {
            "doubleValue": 75.5
          },
          "timestamp": {
            "timeInSeconds": 1609459200,
            "offsetInNanos": 0
          },
          "quality": "GOOD"
        }
      ]
    }
  ]
}
```

### IAM権限要件

**Greengrass Device Role**に必要な権限:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "iotsitewise:BatchPutAssetPropertyValue",
      "Resource": "*",
      "Condition": {
        "StringLike": {
          "iotsitewise:assetHierarchyPath": [
            "/root-asset-id",
            "/root-asset-id/*"
          ]
        }
      }
    }
  ]
}
```

### 特徴

#### メリット
- ✅ SiteWise専用で最も簡単
- ✅ 自動バッファリング・リトライ内蔵
- ✅ 接続断時のデータ保持
- ✅ X.509証明書ベースの認証
- ✅ 最小限の設定で動作

#### 制限事項
- ❌ SiteWise専用（他サービスには送信不可）
- ❌ データ変換機能は限定的

#### 推奨ユースケース
- 産業データのSiteWiseへの標準的な取り込み
- OPC-UA/Modbus等からの産業データ収集
- シンプルなエッジ→クラウド統合

---

## ルート2: Stream Manager（汎用データストリーム処理）

### アーキテクチャ
```
[Custom Component] 
  → [StreamManagerClient] 
    → [ExportDefinition with Config] 
      → [各種AWS Service SDK] 
        → [複数の宛先サービス]
```

### コンポーネント詳細

**コンポーネントID**: `aws.greengrass.StreamManager`

**使用SDK**:
- Stream Manager SDK (Java, Python, Node.js)

**GitHub**:
- [Java SDK](https://github.com/aws-greengrass/aws-greengrass-stream-manager-sdk-java/)
- [Python SDK](https://github.com/aws-greengrass/aws-greengrass-stream-manager-sdk-python/)
- [Node.js SDK](https://github.com/aws-greengrass/aws-greengrass-stream-manager-sdk-js/)

### サポートされる送信先

#### 1. AWS IoT Analytics

**Config**: `IoTAnalyticsConfig`

**API**: `iotanalytics:BatchPutMessage`

**コード例（Python）**:
```python
from stream_manager import (
    StreamManagerClient,
    IoTAnalyticsConfig,
    MessageStreamDefinition,
    ExportDefinition
)

client = StreamManagerClient()

exports = ExportDefinition(
    iot_analytics=[
        IoTAnalyticsConfig(
            identifier="IoTAnalyticsExport",
            iot_channel="my-iot-analytics-channel",
            batch_size=100,
            batch_interval_millis=60000,
            priority=10
        )
    ]
)

client.create_message_stream(
    MessageStreamDefinition(
        name="IoTAnalyticsStream",
        export_definition=exports
    )
)

# データ送信
client.append_message("IoTAnalyticsStream", b'{"sensor": "temp1", "value": 25.5}')
```

**IAM権限**:
```json
{
  "Effect": "Allow",
  "Action": "iotanalytics:BatchPutMessage",
  "Resource": "arn:aws:iotanalytics:region:account:channel/channel-name"
}
```

#### 2. Amazon Kinesis Data Streams

**Config**: `KinesisConfig`

**API**: `kinesis:PutRecords`

**コード例（Python）**:
```python
exports = ExportDefinition(
    kinesis=[
        KinesisConfig(
            identifier="KinesisExport",
            kinesis_stream_name="my-kinesis-stream",
            batch_size=500,
            batch_interval_millis=5000
        )
    ]
)
```

**IAM権限**:
```json
{
  "Effect": "Allow",
  "Action": ["kinesis:PutRecords", "kinesis:ListShards"],
  "Resource": "arn:aws:kinesis:region:account:stream/stream-name"
}
```

#### 3. AWS IoT SiteWise

**Config**: `IoTSiteWiseConfig`

**API**: `iotsitewise:BatchPutAssetPropertyValue`

**コード例（Python）**:
```python
exports = ExportDefinition(
    iot_sitewise=[
        IoTSiteWiseConfig(
            identifier="SiteWiseExport",
            batch_size=10,
            batch_interval_millis=1000
        )
    ]
)

# SiteWise用のデータ形式
sitewise_data = {
    "propertyAlias": "/company/windfarm/turbine1/temperature",
    "propertyValues": [{
        "value": {"doubleValue": 75.5},
        "timestamp": {"timeInSeconds": 1609459200},
        "quality": "GOOD"
    }]
}

client.append_message("SiteWiseStream", json.dumps(sitewise_data).encode())
```

#### 4. Amazon S3

**Config**: `S3ExportTaskExecutorConfig`

**API**: `s3:PutObject`

**コード例（Python）**:
```python
from stream_manager.data import S3ExportTaskExecutorConfig

exports = ExportDefinition(
    s3_task_executor=[
        S3ExportTaskExecutorConfig(
            identifier="S3Export",
            bucket="my-iot-data-bucket",
            key="data/{year}/{month}/{day}/{hour}/{minute}/{second}.json"
        )
    ]
)
```

**IAM権限**:
```json
{
  "Effect": "Allow",
  "Action": [
    "s3:PutObject",
    "s3:AbortMultipartUpload",
    "s3:ListMultipartUploadParts"
  ],
  "Resource": "arn:aws:s3:::bucket-name/*"
}
```

### Stream Manager の主要機能

#### バッファリングとリトライ
- ローカルディスクに永続化
- ネットワーク断時の自動バッファリング
- 接続回復時の自動リトライ（最大5分間隔）

#### 優先度制御
```python
# 高優先度ストリーム
high_priority_config = KinesisConfig(
    identifier="HighPriority",
    kinesis_stream_name="critical-data",
    priority=1  # 低い数値 = 高優先度
)

# 低優先度ストリーム
low_priority_config = KinesisConfig(
    identifier="LowPriority",
    kinesis_stream_name="batch-data",
    priority=10
)
```

#### ストレージ管理
```python
stream_definition = MessageStreamDefinition(
    name="MyStream",
    max_size=268435456,  # 256 MB
    stream_segment_size=16777216,  # 16 MB
    time_to_live_millis=3600000,  # 1時間
    strategy_on_full=StrategyOnFull.OverwriteOldestData
)
```

### 要件
- AWS IoT Greengrass V2コア
- 最小70MB RAM
- StreamManagerコンポーネントへの依存関係設定

---

## ルート3: Firehose Component（大容量ストリーミング）

### アーキテクチャ
```
[Custom Component] 
  → [MQTT Publish to kinesisfirehose/message] 
    → [aws.greengrass.KinesisFirehose] 
      → [Firehose SDK] 
        → [Amazon Data Firehose] 
          → [S3/Redshift/OpenSearch/Iceberg]
```

### コンポーネント詳細

**コンポーネントID**: `aws.greengrass.KinesisFirehose`

**使用SDK**:
- Amazon Kinesis Data Firehose SDK
- 内部でPython実装

**MQTTトピック**:
- 入力（JSON）: `kinesisfirehose/message`
- 入力（バイナリ）: `kinesisfirehose/message/binary/#`
- ステータス出力: `kinesisfirehose/message/status`

### API呼び出し

**Firehose API**:
```
firehose:PutRecord
firehose:PutRecordBatch
```

### 設定例

**コンポーネント設定**:
```json
{
  "DefaultDeliveryStreamArn": "arn:aws:firehose:us-east-1:123456789012:deliverystream/my-stream",
  "DeliveryStreamQueueSize": 5000,
  "PublishInterval": 10
}
```

**データ送信例（Python Lambda）**:
```python
import json
import greengrasssdk

client = greengrasssdk.client('iot-data')

def lambda_handler(event, context):
    data = {
        "device_id": "sensor001",
        "temperature": 25.5,
        "timestamp": int(time.time())
    }
    
    # Firehoseコンポーネントにpublish
    client.publish(
        topic='kinesisfirehose/message',
        queueFullPolicy='AllOrException',
        payload=json.dumps(data)
    )
```

### Firehose配信先設定

#### S3への配信（Iceberg対応）

**最新機能**: 2024年10月からApache Iceberg形式のS3テーブルへの直接配信が可能

**配信ストリーム設定**:
```json
{
  "DeliveryStreamName": "iot-to-iceberg",
  "DeliveryStreamType": "DirectPut",
  "IcebergDestinationConfiguration": {
    "RoleARN": "arn:aws:iam::account:role/firehose-role",
    "CatalogConfiguration": {
      "CatalogARN": "arn:aws:glue:region:account:catalog"
    },
    "DestinationTableConfigurationList": [{
      "DestinationDatabaseName": "iot_database",
      "DestinationTableName": "sensor_data",
      "S3ErrorOutputPrefix": "errors/"
    }],
    "BufferingHints": {
      "SizeInMBs": 128,
      "IntervalInSeconds": 300
    }
  }
}
```

**Icebergテーブルの利点**:
- スキーマ進化（Schema Evolution）
- ACID トランザクション
- タイムトラベルクエリ
- パーティション進化
- 隠しパーティション

#### データ変換（Lambda）

**変換Lambda設定**:
```json
{
  "ProcessingConfiguration": {
    "Enabled": true,
    "Processors": [{
      "Type": "Lambda",
      "Parameters": [{
        "ParameterName": "LambdaArn",
        "ParameterValue": "arn:aws:lambda:region:account:function:transform"
      }]
    }]
  }
}
```

**変換Lambdaコード例**:
```python
import json
import base64

def lambda_handler(event, context):
    output = []
    
    for record in event['records']:
        # デコード
        payload = base64.b64decode(record['data'])
        data = json.loads(payload)
        
        # 変換・エンリッチメント
        transformed = {
            'device_id': data['device_id'],
            'temperature_celsius': data['temperature'],
            'temperature_fahrenheit': data['temperature'] * 9/5 + 32,
            'timestamp': data['timestamp']
        }
        
        # エンコード
        output_record = {
            'recordId': record['recordId'],
            'result': 'Ok',
            'data': base64.b64encode(
                json.dumps(transformed).encode()
            ).decode()
        }
        output.append(output_record)
    
    return {'records': output}
```

### IAM権限

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "firehose:PutRecord",
        "firehose:PutRecordBatch"
      ],
      "Resource": "arn:aws:firehose:region:account:deliverystream/*"
    }
  ]
}
```

### ユースケース
- 大容量データレイク構築
- リアルタイムETLパイプライン
- Iceberg形式での長期保存
- データ変換・フォーマット変換

---

## ルート4: IoT Core Rules（ルールベースルーティング）

### アーキテクチャ
```
[Custom Component] 
  → [IoT Core SDK - MQTT Publish] 
    → [AWS IoT Core MQTT Broker] 
      → [Rules Engine] 
        → [20+種類のアクション] 
          → [各種AWSサービス]
```

### データフロー

#### 1. EdgeからIoT Coreへのデータ送信

**コード例（Python）**:
```python
import json
from awsiot import mqtt_connection_builder

# 接続設定
mqtt_connection = mqtt_connection_builder.mtls_from_path(
    endpoint="xxxxx-ats.iot.us-east-1.amazonaws.com",
    cert_filepath="/greengrass/v2/work/cert.pem",
    pri_key_filepath="/greengrass/v2/work/private.key",
    ca_filepath="/greengrass/v2/work/root-ca.pem",
    client_id="sitewise-edge-001"
)

mqtt_connection.connect().result()

# データ送信
data = {
    "device_id": "turbine-01",
    "temperature": 75.5,
    "pressure": 1013.25,
    "timestamp": int(time.time())
}

mqtt_connection.publish(
    topic="sensor/turbine-01/data",
    payload=json.dumps(data),
    qos=1
)
```

#### 2. IoT Core Rules設定

**SQL文例**:
```sql
SELECT 
  device_id,
  temperature,
  pressure,
  timestamp,
  temperature * 9/5 + 32 AS temperature_f
FROM 'sensor/+/data'
WHERE temperature > 50
```

### Rules Engineアクション

#### SiteWiseアクション

**ルール定義**:
```json
{
  "sql": "SELECT * FROM 'sensor/+/data'",
  "actions": [{
    "iotSiteWise": {
      "putAssetPropertyValueEntries": [{
        "propertyAlias": "/company/windfarm/${topic(2)}/temperature",
        "propertyValues": [{
          "value": {
            "doubleValue": "${temperature}"
          },
          "timestamp": {
            "timeInSeconds": "${floor(timestamp / 1000)}"
          },
          "quality": "GOOD"
        }]
      }],
      "roleArn": "arn:aws:iam::account:role/IoTRuleSiteWiseRole"
    }
  }]
}
```

#### その他の主なアクション

| アクション | 説明 | API |
|----------|------|-----|
| **kinesis** | Kinesis Data Streamsに送信 | kinesis:PutRecord |
| **firehose** | Kinesis Data Firehoseに送信 | firehose:PutRecord |
| **lambda** | Lambda関数を実行 | lambda:InvokeFunction |
| **s3** | S3にオブジェクト作成 | s3:PutObject |
| **dynamoDBv2** | DynamoDBに書き込み | dynamodb:PutItem |
| **sns** | SNSにpublish | sns:Publish |
| **sqs** | SQSにメッセージ送信 | sqs:SendMessage |
| **timestream** | Timestreamに書き込み | timestream:WriteRecords |

### Basic Ingest（コスト削減）

**通常のMQTT**: メッセージング料金が発生

**Basic Ingest**: メッセージング料金なし

**使い方**:
```python
# 通常のトピック
topic = "sensor/data"

# Basic Ingest用トピック（$aws/rules/プレフィックス）
topic = "$aws/rules/MyIoTRule/sensor/data"

mqtt_connection.publish(
    topic=topic,
    payload=json.dumps(data),
    qos=1
)
```

**料金差**:
- 通常: メッセージング料金 + アクション料金
- Basic Ingest: アクション料金のみ

---

## ルート5: カスタムコンポーネント（完全な柔軟性）

### アーキテクチャ
```
[Lambda/Custom Component] 
  → [AWS SDK (Boto3/Java SDK/SDK v2)] 
    → [任意のAWS Service API] 
      → [200+種類のAWSサービス]
```

### SDK選択肢

| 言語 | SDK | パッケージ |
|------|-----|----------|
| Python | Boto3 | `pip install boto3` |
| Java | AWS SDK for Java 2.x | Maven/Gradle |
| JavaScript/Node.js | AWS SDK for JavaScript v3 | `npm install @aws-sdk/client-*` |
| Go | AWS SDK for Go v2 | `go get github.com/aws/aws-sdk-go-v2` |

### 実装例

#### 1. DynamoDBへの書き込み

**コード例（Python）**:
```python
import boto3
import json
from datetime import datetime

dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
table = dynamodb.Table('SensorData')

def lambda_handler(event, context):
    # センサーデータ受信
    sensor_data = event['sensor_data']
    
    # DynamoDBに保存
    item = {
        'device_id': sensor_data['device_id'],
        'timestamp': int(datetime.now().timestamp()),
        'temperature': sensor_data['temperature'],
        'pressure': sensor_data['pressure'],
        'ttl': int(datetime.now().timestamp()) + 2592000  # 30日後
    }
    
    table.put_item(Item=item)
    
    return {
        'statusCode': 200,
        'body': json.dumps('Data stored successfully')
    }
```

**recipe.json**:
```json
{
  "RecipeFormatVersion": "2020-01-25",
  "ComponentName": "com.example.DynamoDBWriter",
  "ComponentVersion": "1.0.0",
  "ComponentType": "aws.greengrass.generic",
  "ComponentDescription": "Writes sensor data to DynamoDB",
  "ComponentPublisher": "Example Corp",
  "ComponentDependencies": {
    "aws.greengrass.TokenExchangeService": {
      "VersionRequirement": ">=2.0.0"
    }
  },
  "Manifests": [{
    "Platform": {
      "os": "linux"
    },
    "Lifecycle": {
      "Run": "python3 {artifacts:path}/dynamodb_writer.py"
    }
  }]
}
```

#### 2. Amazon Timestreamへの書き込み

**コード例（Python）**:
```python
import boto3

timestream_write = boto3.client('timestream-write', region_name='us-east-1')

DATABASE_NAME = 'IoTDatabase'
TABLE_NAME = 'SensorData'

def write_to_timestream(sensor_data):
    current_time = str(int(time.time() * 1000))
    
    records = [{
        'Dimensions': [
            {'Name': 'device_id', 'Value': sensor_data['device_id']},
            {'Name': 'location', 'Value': sensor_data['location']}
        ],
        'MeasureName': 'temperature',
        'MeasureValue': str(sensor_data['temperature']),
        'MeasureValueType': 'DOUBLE',
        'Time': current_time,
        'TimeUnit': 'MILLISECONDS'
    }]
    
    try:
        result = timestream_write.write_records(
            DatabaseName=DATABASE_NAME,
            TableName=TABLE_NAME,
            Records=records
        )
        return result
    except Exception as e:
        print(f"Error writing to Timestream: {e}")
        raise
```

#### 3. 複数サービスへの並列送信

**コード例（Python）**:
```python
import boto3
import concurrent.futures
from typing import Dict, Any

class MultiServiceWriter:
    def __init__(self):
        self.dynamodb = boto3.resource('dynamodb')
        self.s3 = boto3.client('s3')
        self.timestream = boto3.client('timestream-write')
        self.sns = boto3.client('sns')
    
    def write_to_dynamodb(self, data: Dict[str, Any]):
        table = self.dynamodb.Table('SensorData')
        table.put_item(Item=data)
        return "DynamoDB: Success"
    
    def write_to_s3(self, data: Dict[str, Any]):
        key = f"raw/{data['device_id']}/{data['timestamp']}.json"
        self.s3.put_object(
            Bucket='my-iot-bucket',
            Key=key,
            Body=json.dumps(data)
        )
        return "S3: Success"
    
    def write_to_timestream(self, data: Dict[str, Any]):
        # Timestream書き込みロジック
        return "Timestream: Success"
    
    def send_alert_if_needed(self, data: Dict[str, Any]):
        if data['temperature'] > 80:
            self.sns.publish(
                TopicArn='arn:aws:sns:us-east-1:account:alerts',
                Subject='High Temperature Alert',
                Message=f"Temperature {data['temperature']}°C exceeded threshold"
            )
            return "SNS: Alert Sent"
        return "SNS: No alert needed"
    
    def process_sensor_data(self, data: Dict[str, Any]):
        # 並列処理で複数サービスに送信
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            futures = [
                executor.submit(self.write_to_dynamodb, data),
                executor.submit(self.write_to_s3, data),
                executor.submit(self.write_to_timestream, data),
                executor.submit(self.send_alert_if_needed, data)
            ]
            
            results = [f.result() for f in concurrent.futures.as_completed(futures)]
            return results
```

### IAM権限設定

**Greengrass Device Role**:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "dynamodb:PutItem",
        "dynamodb:UpdateItem"
      ],
      "Resource": "arn:aws:dynamodb:*:*:table/SensorData"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::my-iot-bucket/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "timestream:WriteRecords"
      ],
      "Resource": "arn:aws:timestream:*:*:database/IoTDatabase/table/SensorData"
    },
    {
      "Effect": "Allow",
      "Action": [
        "sns:Publish"
      ],
      "Resource": "arn:aws:sns:*:*:alerts"
    }
  ]
}
```

---

## ルート6: その他のビルトインコンポーネント

### CloudWatch Metricsコンポーネント

**コンポーネントID**: `aws.greengrass.Cloudwatch`

**API**: `cloudwatch:PutMetricData`

**使い方**:
```python
import greengrasssdk

client = greengrasssdk.client('iot-data')

metric_data = {
    "request": {
        "namespace": "GreengrassMetrics",
        "metricData": {
            "metricName": "Temperature",
            "value": 25.5,
            "unit": "None",
            "timestamp": int(time.time()),
            "dimensions": [
                {"name": "DeviceId", "value": "sensor001"}
            ]
        }
    }
}

client.publish(
    topic='cloudwatch/metric/put',
    payload=json.dumps(metric_data)
)
```

### SNSコンポーネント

**コンポーネントID**: `aws.greengrass.SNS`

**API**: `sns:Publish`

**使い方**:
```python
sns_message = {
    "request": {
        "subject": "Alert from Edge",
        "message": "Temperature exceeded threshold",
        "topic_arn": "arn:aws:sns:us-east-1:account:alerts"
    }
}

client.publish(
    topic='sns/message',
    payload=json.dumps(sns_message)
)
```

---

## 送信方式の比較

| 項目 | ルート1<br>SiteWise Publisher | ルート2<br>Stream Manager | ルート3<br>Firehose | ルート4<br>IoT Core Rules | ルート5<br>Custom |
|------|---------------------------|------------------------|------------------|----------------------|----------------|
| **設定難易度** | ★☆☆☆☆ | ★★☆☆☆ | ★★★☆☆ | ★★★☆☆ | ★★★★★ |
| **柔軟性** | 低 | 高 | 中 | 高 | 最高 |
| **保守性** | 高 | 高 | 中 | 中 | 低 |
| **バッファリング** | 自動 | 自動 | 自動 | なし | 手動実装 |
| **リトライ** | 自動 | 自動 | 自動 | 手動実装 | 手動実装 |
| **複数宛先** | ✗ | ✓ | ✗ | ✓ | ✓ |
| **データ変換** | 限定的 | プログラマティック | Lambda統合 | SQL変換 | 完全制御 |
| **料金** | 含まれる | 含まれる | Firehose料金 | IoT Core料金 | 各サービス料金 |
| **RAM使用量** | 低 | 中（70MB+） | 低 | 低 | 可変 |

---

## 選択ガイド

### ユースケース別推奨ルート

| ユースケース | 推奨ルート | 理由 |
|-----------|----------|------|
| **産業データの標準的な取り込み** | ルート1 | 最もシンプル、推奨パターン |
| **複数サービスへの送信** | ルート2 | 柔軟性とバッファリング両立 |
| **大容量データレイク** | ルート3 | Iceberg対応、変換機能 |
| **ルールベースルーティング** | ルート4 | 条件分岐、イベント駆動 |
| **時系列DBへの高速書き込み** | ルート5 (Timestream) | 専用最適化 |
| **複雑な変換・集約** | ルート2 or 5 | プログラマティック制御 |
| **アラート通知** | ルート4 or 6 | ルールエンジン/SNS |
| **コスト最優先** | ルート4 (Basic Ingest) | メッセージング料金削減 |

### 組み合わせパターン例

#### パターン1: ハイブリッドアプローチ
```
生産データ → ルート1 (SiteWise Publisher) → SiteWise
      ↓
   ルート2 (Stream Manager) → Kinesis → リアルタイム分析
      ↓
   ルート3 (Firehose) → S3 (Iceberg) → 長期保存
```

#### パターン2: イベント駆動アーキテクチャ
```
センサーデータ → ルート4 (IoT Core Rules) 
                  ├→ 通常データ → SiteWise
                  ├→ 異常値 → Lambda → SNS (アラート)
                  └→ すべて → Firehose → S3
```

#### パターン3: マルチティア分析
```
エッジ → ルート2 (Stream Manager)
         ├→ ホットデータ → Timestream (リアルタイム分析)
         ├→ 集約データ → SiteWise (ダッシュボード)
         └→ 生データ → S3 (長期保存・バッチ分析)
```

---

## まとめ

AWS IoT SiteWise Edgeは、6つの主要なルートでクラウドにデータを送信できます：

1. **SiteWise Publisher**: 産業データの標準的な送信に最適
2. **Stream Manager**: 柔軟な複数宛先対応
3. **Firehose Component**: 大容量データレイク構築
4. **IoT Core Rules**: ルールベースルーティング
5. **Custom Component**: 完全なカスタマイズ
6. **Built-in Components**: 特定サービス統合

選択は、**ユースケース、複雑性、保守性、コスト**のバランスで決定します。ほとんどの産業IoTシナリオでは、**ルート1を基本とし、必要に応じてルート2や3を組み合わせる**アプローチが推奨されます。
