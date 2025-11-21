# AWS IoT SiteWise Edge - クラウド連携方式詳細ガイド

## 概要

このドキュメントでは、AWS IoT SiteWise EdgeからAWSクラウドへのデータ送信方式を、プロトコルレベルではなく**サービス・SDK・クライアントレベル**で詳しく解説します。

---

## データ送信ルートの全体像

SiteWise Edgeからクラウドへのデータ送信には、主に5つのルートがあります：

1. **AWS IoT SiteWise 直接送信** - 最も一般的な方式
2. **Kinesis Firehose → S3/Iceberg** - 大量データ・データレイク向け
3. **Stream Manager 経由** - 柔軟な複数送信先対応
4. **IoT Core Rules Engine** - イベント駆動・複雑なルーティング
5. **バッファリング → S3** - コスト最適化・バッチ処理

---

## ルート1: AWS IoT SiteWise 直接送信（最も一般的）

### アーキテクチャ

```
Edge Collector → Processor → SiteWise Publisher → AWS IoT SiteWise API
                                                   ↓
                                    ホット層 → ウォーム層 → コールド層
```

### コンポーネント詳細

#### Greengrass コンポーネント
- **名前**: `aws.iot.SiteWiseEdgePublisher`
- **バージョン**: 2.0.0以降推奨
- **役割**: エッジで収集したデータをSiteWise APIに送信

#### 使用SDK/API

**AWS SDK**:
- Python: `boto3` (AWS SDK for Python)
- Java: AWS SDK for Java 2.x
- JavaScript/Node.js: AWS SDK for JavaScript v3

**主要API**:
```python
# BatchPutAssetPropertyValue API
import boto3

sitewise = boto3.client('iotsitewise')

response = sitewise.batch_put_asset_property_value(
    entries=[
        {
            'entryId': 'entry-1',
            'assetId': 'asset-123',
            'propertyId': 'prop-456',
            'propertyValues': [
                {
                    'value': {
                        'doubleValue': 75.5
                    },
                    'timestamp': {
                        'timeInSeconds': 1234567890,
                        'offsetInNanos': 0
                    },
                    'quality': 'GOOD'
                }
            ]
        }
    ]
)
```

### データフロー

1. **収集**: コレクターがデバイスからデータ取得
2. **処理**: Processorでメトリクス計算・変換
3. **ストリーム**: Stream Managerにデータ書き込み
4. **送信**: Publisher が BatchPutAssetPropertyValue API 呼び出し
5. **保存**: SiteWise がデータを時系列ストアに保存

### ストレージ階層

**ホット層（Hot Tier）**:
- 最新データ（デフォルト30日）
- 高速アクセス
- リアルタイムクエリ最適化

**ウォーム層（Warm Tier）**:
- 履歴データ（30日～13ヶ月）
- S3ベースのストレージ
- コスト最適化

**コールド層（Cold Tier）**:
- アーカイブデータ（13ヶ月以上）
- S3 Glacierクラス
- 長期保存・コンプライアンス

### 認証・セキュリティ

**デバイス認証**:
- X.509証明書による相互TLS認証
- IoT Coreデバイス証明書

**API権限**:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "iotsitewise:BatchPutAssetPropertyValue"
      ],
      "Resource": "*"
    }
  ]
}
```

### 信頼性機能

- **ローカルバッファリング**: 接続断時のデータ保持
- **自動再送**: 接続回復時の自動リトライ（指数バックオフ）
- **順序保証**: タイムスタンプベースの順序維持
- **重複除去**: エントリIDによる重複検出

### ユースケース

- リアルタイム設備監視
- アセットモデルベースのデータ管理
- KPI計算・ダッシュボード表示
- アラート・通知

---

## ルート2: Kinesis Firehose → S3/Iceberg

### アーキテクチャ

```
Edge Component → Firehose Component → Kinesis Firehose → S3/S3 Tables (Iceberg)
                                                         ↓
                                              Athena, QuickSight, Spark
```

### コンポーネント詳細

#### Greengrass コンポーネント
- **名前**: `aws.greengrass.KinesisFirehose`
- **タイプ**: Lambda コンポーネント
- **プラットフォーム**: Linux のみ
- **要件**: Python 3.7以降

#### 使用Client/API

**Firehose Client**:
```python
import boto3

firehose = boto3.client('firehose')

# 単一レコード送信
response = firehose.put_record(
    DeliveryStreamName='my-stream',
    Record={
        'Data': json.dumps(data_dict).encode('utf-8')
    }
)

# バッチ送信
response = firehose.put_record_batch(
    DeliveryStreamName='my-stream',
    Records=[
        {'Data': json.dumps(record1).encode('utf-8')},
        {'Data': json.dumps(record2).encode('utf-8')},
        # 最大500レコード
    ]
)
```

### コンポーネント設定

```json
{
  "DefaultDeliveryStreamArn": "arn:aws:firehose:region:account:deliverystream/stream-name",
  "DeliveryStreamQueueSize": 5000,
  "MemorySize": 32768,
  "PublishInterval": 10
}
```

### データ配信設定

**Firehose Delivery Stream 設定**:

1. **S3 配信**:
   - 圧縮: GZIP, Snappy, Zip
   - バッファサイズ: 1-128 MB
   - バッファ間隔: 60-900秒

2. **S3 Tables (Iceberg) 配信**:
   - テーブルフォーマット: Apache Iceberg
   - パーティション: 時系列・デバイスID等
   - スキーマ進化: 対応

### データ変換

Firehose でのデータ変換オプション:
- Lambda関数による変換
- レコード形式変換（JSON → Parquet）
- データ圧縮・暗号化

### ユースケース

- 大量データのデータレイク構築
- 長期データ保存（コスト最適化）
- ビッグデータ分析基盤
- ML/AIモデル学習データ収集
- コンプライアンス・監査ログ

### Iceberg形式の利点

- **スキーマ進化**: 後からカラム追加可能
- **タイムトラベル**: 過去のスナップショット参照
- **パーティション進化**: パーティション定義変更可能
- **ACID トランザクション**: データ整合性保証
- **高速クエリ**: Athena, Spark で高速分析

---

## ルート3: Stream Manager 経由（複数送信先）

### アーキテクチャ

```
Custom Component → Stream Manager SDK → Stream Manager
                                        ↓
                    ┌──────────────────┼──────────────────┬──────────────┐
                    ↓                  ↓                  ↓              ↓
            Kinesis Streams    IoT Analytics      Amazon S3      IoT SiteWise
```

### Stream Manager 概要

**役割**:
- ローカルストリーム管理
- エクスポートポリシー制御
- 帯域幅・ストレージ管理
- 優先度ベースのエクスポート

**コンポーネント**:
- **名前**: `aws.greengrass.StreamManager`
- **最小RAM**: 70 MB（ベース）+ ワークロード

### Stream Manager SDK

#### サポート言語
1. **Python**: `greengrasssdk.stream_manager`
2. **Java**: AWS Greengrass Stream Manager SDK for Java
3. **Node.js**: AWS Greengrass Stream Manager SDK for JS

#### Python SDK 使用例

```python
from greengrasssdk.stream_manager import (
    StreamManagerClient,
    MessageStreamDefinition,
    ExportDefinition,
    S3ExportTaskDefinition,
    KinesisConfig,
    IoTAnalyticsConfig,
    IoTSiteWiseConfig
)

# Stream Manager クライアント作成
client = StreamManagerClient()

# ストリーム定義（S3エクスポート）
s3_export = ExportDefinition(
    s3_task_executor=[
        S3ExportTaskDefinition(
            bucket='my-bucket',
            key='data/{timestamp}.json'
        )
    ]
)

# ストリーム作成
client.create_message_stream(
    MessageStreamDefinition(
        name='my-stream',
        max_size=268435456,  # 256 MB
        stream_segment_size=16777216,  # 16 MB
        export_definition=s3_export
    )
)

# データ書き込み
sequence_number = client.append_message(
    stream_name='my-stream',
    data=json.dumps(data_dict).encode()
)
```

### サポートされる送信先

#### 1. Amazon Kinesis Data Streams

**設定**:
```python
kinesis_config = KinesisConfig(
    identifier='kinesis-export',
    kinesis_stream_name='my-kinesis-stream',
    batch_size=10,
    batch_interval_millis=5000
)
```

**用途**:
- リアルタイムストリーミング分析
- データパイプライン構築
- Lambda によるイベント処理

#### 2. AWS IoT Analytics

**設定**:
```python
iot_analytics_config = IoTAnalyticsConfig(
    identifier='analytics-export',
    iot_channel='my-channel',
    batch_size=100,
    batch_interval_millis=60000
)
```

**用途**:
- 時系列データ分析
- SQLベースのクエリ
- ダッシュボード作成

#### 3. Amazon S3

**設定**:
```python
s3_config = S3ExportTaskDefinition(
    bucket='my-bucket',
    key='factory-data/{timestamp}.json',
    multipart_upload_minimum_part_size_bytes=5242880  # 5 MB
)
```

**用途**:
- データレイク
- バックアップ
- 長期アーカイブ

#### 4. AWS IoT SiteWise

**設定**:
```python
sitewise_config = IoTSiteWiseConfig(
    identifier='sitewise-export',
    batch_size=10,
    batch_interval_millis=5000
)
```

**データ形式**:
```json
{
  "propertyAlias": "/factory/line1/temperature",
  "propertyValues": [
    {
      "value": {"doubleValue": 75.5},
      "timestamp": {"timeInSeconds": 1234567890},
      "quality": "GOOD"
    }
  ]
}
```

### ストリーム管理機能

**ストレージポリシー**:
- 最大サイズ
- セグメントサイズ
- 保持期間
- 永続化（メモリ/ディスク）

**エクスポートポリシー**:
- 優先度（1-10）
- バッチサイズ
- バッチ間隔
- リトライ設定

### ユースケース

- 柔軟なデータルーティング
- 複数送信先への同時配信
- ストリーム処理パイプライン
- エッジでのデータ集約

---

## ルート4: IoT Core Rules Engine 経由

### アーキテクチャ

```
Edge Component → MQTT Publish → IoT Core → Rules Engine → 複数のアクション
                                                          ↓
                            Lambda, DynamoDB, SNS, SQS, Kinesis, S3, etc.
```

### MQTT トピックへの発行

#### Greengrass での MQTT 発行

```python
import awsiot.greengrasscoreipc.client as client
from awsiot.greengrasscoreipc.model import PublishToIoTCoreRequest

ipc_client = client.GreengrassCoreIPCClient()

# IoT Core にパブリッシュ
request = PublishToIoTCoreRequest(
    topic_name='factory/line1/temperature',
    qos='1',
    payload=json.dumps({
        'deviceId': 'sensor-001',
        'temperature': 75.5,
        'timestamp': 1234567890
    }).encode()
)

operation = ipc_client.new_publish_to_iot_core()
operation.activate(request)
```

### IoT Rules Engine 設定

#### ルール例 1: Lambda 呼び出し

```sql
SELECT 
  deviceId,
  temperature,
  timestamp
FROM 'factory/line1/temperature'
WHERE temperature > 80
```

**アクション**: Lambda 関数実行
- 異常検知・アラート
- カスタム処理・変換
- 外部API呼び出し

#### ルール例 2: DynamoDB 保存

```sql
SELECT 
  deviceId AS device_id,
  temperature,
  timestamp
FROM 'factory/+/temperature'
```

**アクション**: DynamoDB テーブル書き込み
- リアルタイムデータストア
- 最新値の保持
- デバイス状態管理

#### ルール例 3: SNS 通知

```sql
SELECT 
  deviceId,
  temperature,
  'High temperature alert' AS message
FROM 'factory/line1/temperature'
WHERE temperature > 85
```

**アクション**: SNS トピック発行
- メール通知
- SMS通知
- モバイルプッシュ通知

#### ルール例 4: Kinesis Streams 送信

```sql
SELECT * FROM 'factory/#'
```

**アクション**: Kinesis Data Streams 書き込み
- リアルタイム分析
- ストリーム処理
- データパイプライン

### IoT Core の利点

- **SQLベースのフィルタリング**: 複雑な条件分岐
- **データ変換**: ペイロード変換・エンリッチメント
- **複数アクション**: 1つのメッセージから複数のアクション実行
- **マネージドサービス**: スケーラビリティ・可用性

### ユースケース

- イベント駆動アーキテクチャ
- 条件ベースのアラート
- データルーティング・分岐
- リアルタイム通知
- 複雑なワークフロー

---

## ルート5: バッファリング → S3 送信

### アーキテクチャ

```
Edge Collector → Local Buffer (Parquet) → S3 Upload → SiteWise Import (Optional)
```

### Destination 設定（MQTT-enabled Gateway）

#### Buffered Destination 作成

**AWS Console での設定**:
1. SiteWise Edge Gateway 選択
2. "Destinations" タブ
3. "Add destination" → "Buffered using S3"

**設定項目**:
- S3 バケット ARN
- プレフィックス
- ローテーション期間
- 保持期間
- SiteWise Import ポリシー

#### 設定例（AWS CLI）

```bash
aws iotsitewise update-gateway-capability-configuration \
  --gateway-id gateway-123 \
  --capability-namespace iotsitewise:destinationsv1 \
  --capability-configuration '{
    "destinations": [
      {
        "type": "S3_BUFFERED",
        "name": "buffered-destination",
        "s3Configuration": {
          "targetBucketARN": "arn:aws:s3:::my-bucket",
          "prefix": "factory-data/",
          "rotationPeriodSeconds": 3600,
          "retentionPeriodSeconds": 86400,
          "siteWiseImportPolicy": "DELETE_AFTER_IMPORT"
        }
      }
    ]
  }'
```

### Parquet 形式の利点

**列指向フォーマット**:
- 圧縮効率が高い（通常 10:1 ～ 50:1）
- 列単位のアクセスが高速
- 分析クエリに最適化

**スキーマ情報の保持**:
- データ型情報を含む
- メタデータの保存
- スキーマ進化対応

### データフロー

1. **収集**: コレクターがデバイスからデータ取得
2. **バッファリング**: ローカルでParquet形式に変換・保存
3. **ローテーション**: 設定期間ごとにファイル作成
4. **アップロード**: S3にバッチアップロード
5. **インポート**: （オプション）SiteWise にインポート
6. **削除**: インポート後、S3から削除（ポリシー設定による）

### SiteWise Import ポリシー

**KEEP**:
- S3とSiteWise両方に保持
- 冗長性・バックアップ

**DELETE_AFTER_IMPORT**:
- SiteWiseインポート後、S3から削除
- コスト最適化

**NO_IMPORT**:
- S3のみに保存（SiteWise インポートなし）
- データレイク専用

### ユースケース

- 帯域幅制限環境
- コスト最適化（ストレージ・転送料）
- バッチ処理ワークフロー
- 履歴データ分析
- データレイク統合
- オフライン環境での一時保存

---

## ルート比較表

| ルート | レイテンシ | コスト | 柔軟性 | 複雑度 | 主な用途 |
|-------|----------|-------|-------|-------|---------|
| **1. SiteWise直接** | 低 | 中 | 低 | 低 | リアルタイム監視 |
| **2. Firehose→S3** | 中 | 低 | 中 | 中 | データレイク |
| **3. Stream Manager** | 低 | 中 | 高 | 高 | 複雑なルーティング |
| **4. IoT Core Rules** | 低 | 中 | 高 | 中 | イベント駆動 |
| **5. バッファ→S3** | 高 | 低 | 低 | 低 | バッチ処理 |

---

## 認証・セキュリティ

### 共通のセキュリティ設定

**デバイス証明書**:
```bash
# IoT Core に証明書登録
aws iot create-keys-and-certificate \
  --set-as-active \
  --certificate-pem-outfile device.cert.pem \
  --public-key-outfile device.public.key \
  --private-key-outfile device.private.key
```

**IAM ロール（Greengrass Token Exchange）**:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "iotsitewise:BatchPutAssetPropertyValue",
        "firehose:PutRecord",
        "firehose:PutRecordBatch",
        "kinesis:PutRecord",
        "s3:PutObject",
        "iot:Publish"
      ],
      "Resource": "*"
    }
  ]
}
```

### 暗号化

**転送中の暗号化**:
- TLS 1.2 以降
- X.509証明書による相互認証

**保存時の暗号化**:
- S3: SSE-S3, SSE-KMS
- SiteWise: KMS による暗号化
- ローカル: ディスク暗号化推奨

---

## ベストプラクティス

### 1. ルート選択ガイドライン

**リアルタイム監視が必要**:
→ ルート1（SiteWise直接）または ルート4（IoT Core）

**大量データ・長期保存**:
→ ルート2（Firehose→S3/Iceberg）

**柔軟なルーティングが必要**:
→ ルート3（Stream Manager）

**コスト最適化優先**:
→ ルート5（バッファ→S3）

**イベント駆動・通知**:
→ ルート4（IoT Core Rules）

### 2. ハイブリッド構成

複数ルートの組み合わせ例:

```
Edge Device
  ├─→ SiteWise直接（リアルタイムデータ）
  ├─→ Firehose→S3（全データアーカイブ）
  └─→ IoT Core（アラート通知）
```

### 3. エラーハンドリング

**リトライ戦略**:
- 指数バックオフ
- 最大リトライ回数設定
- デッドレターキュー

**モニタリング**:
- CloudWatch Metrics
- CloudWatch Logs
- X-Ray トレーシング

### 4. パフォーマンス最適化

**バッチサイズ**:
- SiteWise: 最大10エントリ/リクエスト
- Firehose: 最大500レコード/バッチ

**圧縮**:
- GZIP圧縮でデータ転送量削減
- Parquet形式で高圧縮率

**並列処理**:
- 複数ストリームの並列エクスポート
- スレッドプールの最適化

---

## トラブルシューティング

### よくある問題と解決策

#### 1. データが送信されない

**確認項目**:
- IAMロールの権限
- ネットワーク接続
- 証明書の有効性
- ログの確認（CloudWatch Logs）

#### 2. レイテンシが高い

**対策**:
- バッチサイズの調整
- ローカルバッファの設定見直し
- ネットワーク帯域幅の確認

#### 3. コストが高い

**対策**:
- バッファリング経由に変更
- データ圧縮の有効化
- 不要なデータのフィルタリング
- ストレージ階層の見直し

---

## まとめ

AWS IoT SiteWise Edgeは、5つの異なるルートでクラウドにデータを送信できます：

1. **SiteWise直接送信**: 最もシンプル・リアルタイム監視向け
2. **Firehose→S3/Iceberg**: 大量データ・データレイク構築向け
3. **Stream Manager**: 柔軟なマルチ送信先対応
4. **IoT Core Rules**: イベント駆動・複雑なルーティング
5. **バッファ→S3**: コスト最適化・バッチ処理向け

用途・要件に応じて、これらのルートを組み合わせることで、最適なIoTデータパイプラインを構築できます。
