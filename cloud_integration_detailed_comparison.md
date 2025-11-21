# AWS IoT SiteWise Edge - クラウド連携方式 詳細比較表

## 5つのルート全体比較

| 項目 | ルート1: SiteWise直接 | ルート2: Firehose→S3 | ルート3: Stream Manager | ルート4: IoT Core Rules | ルート5: バッファ→S3 |
|------|---------------------|-------------------|---------------------|-------------------|------------------|
| **コンポーネント** | SiteWiseEdgePublisher | KinesisFirehose | Stream Manager | MQTT Publisher | Buffered Destination |
| **SDK/Client** | AWS SDK (boto3等) | Firehose Client | Stream Manager SDK | IoT Core SDK | 自動管理 |
| **プロトコル** | HTTPS over TLS | HTTPS over TLS | HTTPS over TLS | MQTT over TLS | HTTPS over TLS |
| **レイテンシ** | 低（秒単位） | 中（分単位） | 低（秒単位） | 低（秒単位） | 高（時間単位） |
| **スループット** | 中 | 高 | 高 | 中 | 高 |
| **バッチサイズ** | 最大10エントリ | 最大500レコード | 設定可能 | メッセージ単位 | 自動バッチ |
| **データ形式** | JSON | JSON/バイナリ | 柔軟 | JSON | Parquet |
| **圧縮** | なし | GZIP/Snappy/Zip | なし | なし | Parquet自動圧縮 |
| **コスト/GB** | 高 | 低 | 中 | 中 | 最低 |
| **実装複雑度** | 低 | 中 | 高 | 中 | 低 |
| **オフライン対応** | ○（バッファあり） | ○（バッファあり） | ○（ストリーム） | △（限定的） | ◎（長期バッファ） |
| **送信先数** | 1（SiteWise） | 1（S3/Redshift等） | 複数可能 | 複数可能 | 1（S3） |

## コンポーネント詳細比較

### Greengrass コンポーネント

| コンポーネント | ID | タイプ | プラットフォーム | 言語要件 | 必須/オプション |
|-------------|----|----|------------|---------|-------------|
| **SiteWise Publisher** | aws.iot.SiteWiseEdgePublisher | ビルトイン | Linux/Windows | なし | 必須 |
| **Firehose** | aws.greengrass.KinesisFirehose | Lambda | Linux のみ | Python 3.7+ | オプション |
| **Stream Manager** | aws.greengrass.StreamManager | ビルトイン | Linux/Windows | なし | オプション |
| **Custom MQTT** | カスタム | 任意 | Linux/Windows | 任意 | カスタム |
| **Buffered Dest** | Publisher内包 | ビルトイン | Linux/Windows | なし | オプション |

### SDK/Client比較

| ルート | SDK/Client名 | 言語サポート | インストール方法 | ドキュメント充実度 |
|-------|------------|------------|---------------|----------------|
| **SiteWise直接** | AWS SDK | Python, Java, JS, .NET, Go, Ruby, PHP | pip, maven, npm等 | ◎ |
| **Firehose** | Boto3 Firehose Client | Python, Java, JS, .NET, Go等 | pip, maven, npm等 | ◎ |
| **Stream Manager** | Stream Manager SDK | Python, Java, Node.js | GitHub, Maven | ○ |
| **IoT Core** | Greengrass IPC SDK | Python, Java, C++ | GitHub | ○ |
| **バッファ** | 不要（自動） | N/A | N/A | ○ |

## API/メソッド詳細比較

### ルート1: SiteWise直接送信

| API | メソッド | 最大バッチ | レート制限 | リトライ | 用途 |
|-----|---------|----------|----------|---------|------|
| BatchPutAssetPropertyValue | POST | 10エントリ | 1000 TPS | SDK自動 | 時系列データ送信 |
| PutAssetPropertyValueEntry | - | - | - | - | バッチエントリ構造 |

**リクエスト例**:
```python
{
  "entries": [
    {
      "entryId": "entry-1",
      "assetId": "asset-123",
      "propertyId": "property-456",
      "propertyValues": [{
        "value": {"doubleValue": 75.5},
        "timestamp": {"timeInSeconds": 1234567890},
        "quality": "GOOD"
      }]
    }
  ]
}
```

### ルート2: Firehose送信

| API | メソッド | 最大バッチ | レート制限 | 用途 |
|-----|---------|----------|----------|------|
| PutRecord | POST | 1レコード | 5000 レコード/秒 | 単一送信 |
| PutRecordBatch | POST | 500レコード | 5000 レコード/秒 | バッチ送信 |

**レコード制限**:
- 最大レコードサイズ: 1 MB
- バッチ最大サイズ: 4 MB

### ルート3: Stream Manager SDK

| メソッド | 機能 | 戻り値 | 例外 |
|---------|------|-------|------|
| create_message_stream() | ストリーム作成 | なし | StreamManagerException |
| append_message() | メッセージ追加 | sequence_number | StreamManagerException |
| read_messages() | メッセージ読取 | List[Message] | StreamManagerException |
| delete_message_stream() | ストリーム削除 | なし | StreamManagerException |

**ExportDefinition 種別**:
1. S3ExportTaskDefinition
2. KinesisConfig
3. IoTAnalyticsConfig
4. IoTSiteWiseConfig

### ルート4: IoT Core Rules

| SQL関数 | 用途 | 例 |
|---------|------|-----|
| topic() | トピック名取得 | `SELECT topic() AS topic` |
| timestamp() | タイムスタンプ取得 | `SELECT timestamp() AS ts` |
| * | 全フィールド | `SELECT * FROM 'topic/#'` |
| WHERE | フィルタリング | `WHERE temp > 80` |

**アクション種別**:
- Lambda呼び出し
- DynamoDB書き込み
- SNS/SQS発行
- Kinesis Streams
- Firehose
- S3書き込み
- Timestream書き込み

### ルート5: バッファ→S3

| 設定項目 | 説明 | デフォルト | 範囲 |
|---------|------|----------|------|
| rotationPeriodSeconds | ローテーション間隔 | 3600 | 300-86400 |
| retentionPeriodSeconds | ローカル保持期間 | 86400 | 3600-2592000 |
| targetBucketARN | S3バケット | 必須 | - |
| prefix | S3プレフィックス | "" | 任意 |

## データ形式・スキーマ比較

### ルート1: SiteWise形式

```json
{
  "entryId": "unique-id",
  "assetId": "asset-123",
  "propertyId": "prop-456",
  "propertyValues": [
    {
      "value": {
        "doubleValue": 75.5  // または booleanValue, integerValue, stringValue
      },
      "timestamp": {
        "timeInSeconds": 1234567890,
        "offsetInNanos": 0
      },
      "quality": "GOOD"  // GOOD, BAD, UNCERTAIN
    }
  ]
}
```

**プロパティエイリアス使用**:
```json
{
  "propertyAlias": "/factory/line1/temperature",
  "propertyValues": [...]
}
```

### ルート2: Firehose形式

**柔軟なJSON**:
```json
{
  "deviceId": "sensor-001",
  "temperature": 75.5,
  "pressure": 101.3,
  "timestamp": 1234567890,
  "location": {
    "factory": "Tokyo",
    "line": "Line-1"
  }
}
```

**変換後Parquet**:
- 列指向フォーマット
- スキーマメタデータ保持
- 高圧縮率

### ルート3: Stream Manager形式

**SiteWise送信用**:
```json
{
  "propertyAlias": "/factory/temperature",
  "propertyValues": [{...}]
}
```

**Kinesis送信用**:
```json
{
  "partitionKey": "sensor-001",
  "data": {...}  // 任意のJSON
}
```

### ルート4: IoT Core形式

**MQTTペイロード**:
```json
{
  "deviceId": "sensor-001",
  "metrics": {
    "temperature": 75.5,
    "humidity": 60
  },
  "timestamp": 1234567890
}
```

### ルート5: Parquet形式

**スキーマ定義**:
```
message iot_data {
  required int64 timestamp;
  required binary deviceId (UTF8);
  optional double temperature;
  optional double pressure;
  optional binary quality (UTF8);
}
```

## コスト比較（概算）

### データ転送コスト（1GBあたり）

| ルート | データ転送料 | API呼び出し | ストレージ | 合計概算 |
|-------|-----------|-----------|----------|---------|
| **1. SiteWise** | $0.09 | $0.10（BatchPut） | 含まれる | **$0.19** |
| **2. Firehose** | $0.09 | $0.029（PutRecord） | $0.023（S3） | **$0.14** |
| **3. Stream Manager** | $0.09 | 送信先依存 | 送信先依存 | **$0.10-0.20** |
| **4. IoT Core** | $0.09 | $5/百万メッセージ | 送信先依存 | **$0.10-0.20** |
| **5. バッファ→S3** | $0.09 | なし | $0.023（S3） | **$0.11** |

### 月間100GBのデータ送信時のコスト例

| ルート | 月額コスト | 特記事項 |
|-------|----------|---------|
| **SiteWise直接** | $19 | ホット層含む |
| **Firehose→S3** | $14 | Icebergは追加料金なし |
| **Stream Manager→各種** | $10-20 | 送信先により変動 |
| **IoT Core→各種** | $10-20 | メッセージ数に依存 |
| **バッファ→S3** | $11 | 最もコスト効率的 |

## パフォーマンス比較

### スループット

| ルート | 最大スループット | 推奨値 | ボトルネック要因 |
|-------|---------------|-------|--------------|
| **SiteWise** | 1,000 TPS | 500 TPS | API制限 |
| **Firehose** | 5,000レコード/秒 | 2,000レコード/秒 | Delivery Stream制限 |
| **Stream Manager** | 送信先依存 | - | ローカルディスク |
| **IoT Core** | 20,000メッセージ/秒 | 10,000メッセージ/秒 | アカウント制限 |
| **バッファ→S3** | 制限なし（バッファ） | - | ローカルディスク |

### レイテンシ

| ルート | 平均レイテンシ | P99レイテンシ | オフライン時 |
|-------|-------------|-------------|------------|
| **SiteWise** | 1-3秒 | 5-10秒 | バッファ蓄積 |
| **Firehose** | 60-900秒 | 15分 | バッファ蓄積 |
| **Stream Manager** | 1-5秒 | 10-30秒 | ストリーム蓄積 |
| **IoT Core** | 0.5-2秒 | 3-5秒 | 限定的バッファ |
| **バッファ→S3** | 1-24時間 | 48時間 | 無制限蓄積 |

## 信頼性・可用性比較

| ルート | リトライ機能 | バッファ容量 | 順序保証 | 重複除去 |
|-------|-----------|------------|---------|---------|
| **SiteWise** | ◎（SDK自動） | ディスク依存 | ○（タイムスタンプ） | ○（entryId） |
| **Firehose** | ◎（自動） | ディスク依存 | △（ベストエフォート） | △ |
| **Stream Manager** | ◎（設定可能） | 設定可能 | ○（順序保持） | ○ |
| **IoT Core** | ○（QoS依存） | 限定的 | △（QoS1で可能） | △ |
| **バッファ→S3** | ◎（自動） | 大容量可能 | ○（ファイル単位） | ○ |

## セキュリティ比較

### 認証方式

| ルート | 認証方式 | 認証情報 | 証明書 |
|-------|---------|---------|-------|
| **SiteWise** | X.509 + IAM | Greengrass Token Exchange | 必須 |
| **Firehose** | X.509 + IAM | Greengrass Token Exchange | 必須 |
| **Stream Manager** | ローカル認証 | Greengrass内部 | 必須 |
| **IoT Core** | X.509 | デバイス証明書 | 必須 |
| **バッファ→S3** | X.509 + IAM | Greengrass Token Exchange | 必須 |

### 暗号化

| ルート | 転送中 | 保存時（Edge） | 保存時（Cloud） |
|-------|-------|-------------|-------------|
| **SiteWise** | TLS 1.2+ | 任意 | KMS |
| **Firehose** | TLS 1.2+ | 任意 | SSE-S3/KMS |
| **Stream Manager** | TLS 1.2+ | 任意 | 送信先依存 |
| **IoT Core** | TLS 1.2+ | 任意 | なし（通過のみ） |
| **バッファ→S3** | TLS 1.2+ | 任意 | SSE-S3/KMS |

## ユースケース適合性マトリクス

| ユースケース | ルート1 | ルート2 | ルート3 | ルート4 | ルート5 |
|------------|---------|---------|---------|---------|---------|
| **リアルタイム監視** | ◎ | △ | ○ | ◎ | × |
| **異常検知・アラート** | ○ | × | ○ | ◎ | × |
| **データレイク構築** | △ | ◎ | ○ | △ | ◎ |
| **長期アーカイブ** | ○ | ◎ | ○ | △ | ◎ |
| **ML/AI学習データ** | △ | ◎ | ○ | △ | ◎ |
| **コスト最適化** | △ | ○ | ○ | ○ | ◎ |
| **複雑なルーティング** | × | × | ◎ | ◎ | × |
| **オフライン環境** | ○ | ○ | ○ | △ | ◎ |
| **ストリーム分析** | △ | ○ | ◎ | ○ | × |
| **イベント駆動処理** | × | × | ○ | ◎ | × |

◎: 最適  ○: 適している  △: 可能だが非推奨  ×: 不適切

## 制限・クォータ比較

### API制限

| ルート | API | レート制限 | バーストキャパシティ | 引き上げ可能 |
|-------|-----|----------|------------------|-----------|
| **SiteWise** | BatchPutAssetPropertyValue | 1,000 TPS | あり | ○ |
| **Firehose** | PutRecord | 5,000レコード/秒 | あり | ○ |
| **Firehose** | PutRecordBatch | 5,000レコード/秒 | あり | ○ |
| **Stream Manager** | N/A（ローカル） | なし | - | - |
| **IoT Core** | Publish | 20,000メッセージ/秒 | あり | ○ |

### リソース制限

| リソース | ルート1 | ルート2 | ルート3 | ルート4 | ルート5 |
|---------|---------|---------|---------|---------|---------|
| **同時接続数** | 制限なし | 制限なし | 制限なし | 500K/アカウント | 制限なし |
| **ストリーム数** | - | - | 1000/デバイス | - | - |
| **バッファサイズ** | ディスク依存 | ディスク依存 | 設定可能 | 限定的 | ディスク依存 |
| **メッセージサイズ** | 256KB | 1MB | 128KB推奨 | 128KB | 制限なし（バッチ） |

## モニタリング・ログ比較

### CloudWatch Metrics

| ルート | 主要メトリクス | カスタムメトリクス | ログ出力 |
|-------|--------------|-----------------|---------|
| **SiteWise** | SuccessfulRequests, FailedRequests | ○ | ○ |
| **Firehose** | IncomingRecords, DeliveryToS3 | ○ | ○ |
| **Stream Manager** | StreamSize, ExportSuccess | ○ | ○ |
| **IoT Core** | PublishIn, PublishOut | ○ | ○ |
| **バッファ→S3** | BufferSize, UploadSuccess | ○ | ○ |

### ログレベル

| コンポーネント | デフォルト | 変更可能 | ログ出力先 |
|-------------|----------|---------|-----------|
| **SiteWise Publisher** | INFO | ○ | CloudWatch Logs |
| **Firehose Component** | INFO | ○ | CloudWatch Logs |
| **Stream Manager** | INFO | ○ | CloudWatch Logs |
| **IoT Core** | INFO | ○ | CloudWatch Logs |

## トラブルシューティング比較

| 問題 | ルート1 | ルート2 | ルート3 | ルート4 | ルート5 |
|------|---------|---------|---------|---------|---------|
| **接続エラー診断** | 容易 | 容易 | 中程度 | 容易 | 容易 |
| **データ欠損検出** | 容易 | やや困難 | 容易 | やや困難 | 容易 |
| **パフォーマンス問題** | 容易 | 容易 | やや困難 | 容易 | 容易 |
| **権限エラー** | 容易 | 容易 | 中程度 | 容易 | 容易 |
| **設定ミス検出** | 容易 | 中程度 | やや困難 | 中程度 | 容易 |

## 推奨構成パターン

### パターン1: シンプル構成

```
Edge → SiteWise直接 → ホット層 → ダッシュボード
```

**適用**:
- 小規模工場
- リアルタイム監視のみ
- シンプルな運用

### パターン2: データレイク統合

```
Edge → Firehose → S3 (Iceberg) → Athena/QuickSight
```

**適用**:
- 大量データ
- 履歴分析
- コスト重視

### パターン3: ハイブリッド構成

```
Edge → ┬→ SiteWise直接（リアルタイム）
       ├→ Firehose→S3（アーカイブ）
       └→ IoT Core→Lambda（アラート）
```

**適用**:
- 大規模工場
- 複数の要件
- 柔軟性重視

### パターン4: オフライン対応

```
Edge → バッファ→S3 → SiteWise Import
```

**適用**:
- 帯域幅制限
- 接続不安定
- コスト最適化

## まとめ・選択ガイド

### 迷った時のフローチャート

```
リアルタイム監視が最優先？
 ├─ はい → ルート1（SiteWise直接）
 └─ いいえ
     ↓
    大量データ（TB級）を扱う？
     ├─ はい → ルート2（Firehose→S3）
     └─ いいえ
         ↓
        複雑なルーティングが必要？
         ├─ はい → ルート3（Stream Manager）
         └─ いいえ
             ↓
            イベント駆動処理が必要？
             ├─ はい → ルート4（IoT Core Rules）
             └─ いいえ → ルート5（バッファ→S3）
```

### 最終推奨

| 優先事項 | 第一候補 | 第二候補 |
|---------|---------|---------|
| **レイテンシ最小化** | ルート1 | ルート4 |
| **コスト最小化** | ルート5 | ルート2 |
| **柔軟性最大化** | ルート3 | ルート4 |
| **実装の容易さ** | ルート1 | ルート5 |
| **スケーラビリティ** | ルート2 | ルート3 |
| **オフライン対応** | ルート5 | ルート3 |
