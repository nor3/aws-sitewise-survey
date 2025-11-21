# AWS IoT SiteWise Edge → Cloud データ送信方式 Mermaid図集

## 全体アーキテクチャ図

```mermaid
graph TB
    subgraph Edge["🔧 SiteWise Edge (Greengrass V2)"]
        direction TB
        
        subgraph Route1["📍 ルート1: SiteWise Publisher (推奨)"]
            Publisher["IoT SiteWise Publisher<br/>aws.iot.SiteWiseEdgePublisher"]
            SDK1["SiteWise API SDK<br/>BatchPutAssetPropertyValue<br/>HTTPS/TLS 1.2+"]
            Publisher --> SDK1
        end
        
        subgraph Route2["📍 ルート2: Stream Manager (汎用)"]
            StreamMgr["Stream Manager<br/>aws.greengrass.StreamManager<br/>StreamManagerClient SDK"]
            
            subgraph SM_Configs["Export Configurations"]
                IoTAConfig["IoTAnalyticsConfig<br/>BatchPutMessage"]
                KinesisConfig["KinesisConfig<br/>PutRecords"]
                SWConfig["IoTSiteWiseConfig<br/>BatchPutAssetPropertyValue"]
                S3Config["S3ExportTaskExecutorConfig<br/>PutObject"]
            end
            
            StreamMgr --> IoTAConfig
            StreamMgr --> KinesisConfig
            StreamMgr --> SWConfig
            StreamMgr --> S3Config
        end
        
        subgraph Route3["📍 ルート3: Firehose Component"]
            FirehoseComp["Firehose Component<br/>aws.greengrass.KinesisFirehose"]
            FirehoseSDK["Firehose SDK<br/>PutRecord/PutRecordBatch<br/>Topic: kinesisfirehose/message"]
            FirehoseComp --> FirehoseSDK
        end
        
        subgraph Route4["📍 ルート4: IoT Core Rules"]
            CustomComp1["Custom Component<br/>MQTT Publish<br/>IoT Core SDK"]
            IoTCore["AWS IoT Core<br/>Rules Engine<br/>MQTT Broker"]
            RulesAction["Rules Actions<br/>SQL変換<br/>20+ Actions"]
            CustomComp1 --> IoTCore
            IoTCore --> RulesAction
        end
        
        subgraph Route5["📍 ルート5: Custom Component"]
            CustomComp2["Lambda/Custom Component<br/>Python/Java/Node.js"]
            AWSSDK["AWS SDK<br/>Boto3/SDK v2<br/>任意のサービスAPI"]
            CustomComp2 --> AWSSDK
        end
        
        subgraph Route6["📍 ルート6: Built-in Components"]
            CW["CloudWatch Component<br/>aws.greengrass.Cloudwatch<br/>PutMetricData"]
            SNS["SNS Component<br/>aws.greengrass.SNS<br/>Publish"]
        end
    end
    
    subgraph Cloud["☁️ AWS Cloud Services"]
        direction TB
        
        subgraph SiteWise_Services["AWS IoT SiteWise"]
            SW1["時系列データストア<br/>アセット管理<br/>TQV形式"]
        end
        
        subgraph Analytics_Services["Analytics & Streaming"]
            IoTA["IoT Analytics<br/>チャネル→データセット<br/>高度な分析"]
            Kinesis["Kinesis Data Streams<br/>リアルタイムストリーム<br/>集約・処理"]
        end
        
        subgraph Storage_Services["Storage & Data Lake"]
            S3["Amazon S3<br/>オブジェクトストレージ<br/>長期保存"]
            Firehose["Data Firehose<br/>配信ストリーム<br/>変換・バッファリング"]
            Iceberg["S3 Tables<br/>Apache Iceberg<br/>ACID/Schema Evolution"]
        end
        
        subgraph Other_Services["その他のサービス"]
            DDB["DynamoDB<br/>NoSQL"]
            TS["Timestream<br/>時系列DB"]
            Lambda["Lambda<br/>サーバーレス"]
            CWS["CloudWatch<br/>監視・ログ"]
            SNSS["SNS<br/>通知"]
        end
    end
    
    %% Route 1 Connections
    SDK1 ==>|"HTTPS/TLS<br/>X.509認証"| SW1
    
    %% Route 2 Connections
    IoTAConfig ==>|"API Call"| IoTA
    KinesisConfig ==>|"API Call"| Kinesis
    SWConfig ==>|"API Call"| SW1
    S3Config ==>|"API Call"| S3
    
    %% Route 3 Connections
    FirehoseSDK ==>|"API Call"| Firehose
    Firehose ==>|"配信"| S3
    Firehose ==>|"配信"| Iceberg
    
    %% Route 4 Connections
    RulesAction ==>|"Action"| SW1
    RulesAction ==>|"Action"| Kinesis
    RulesAction ==>|"Action"| Lambda
    RulesAction ==>|"Action"| DDB
    
    %% Route 5 Connections
    AWSSDK ==>|"API Call"| DDB
    AWSSDK ==>|"API Call"| TS
    AWSSDK ==>|"API Call"| Lambda
    AWSSDK ==>|"API Call"| SNSS
    
    %% Route 6 Connections
    CW ==>|"Metrics"| CWS
    SNS ==>|"Messages"| SNSS
    
    %% Styling
    classDef edgeComponent fill:#FF9900,stroke:#232F3E,stroke-width:2px,color:#fff
    classDef sdkBox fill:#4A90E2,stroke:#232F3E,stroke-width:2px,color:#fff
    classDef cloudService fill:#527FFF,stroke:#232F3E,stroke-width:2px,color:#fff
    classDef storageService fill:#3B8E57,stroke:#232F3E,stroke-width:2px,color:#fff
    
    class Publisher,StreamMgr,FirehoseComp,CustomComp1,CustomComp2,CW,SNS edgeComponent
    class SDK1,IoTAConfig,KinesisConfig,SWConfig,S3Config,FirehoseSDK,IoTCore,RulesAction,AWSSDK sdkBox
    class SW1,IoTA,Kinesis,Firehose,DDB,TS,Lambda,CWS,SNSS cloudService
    class S3,Iceberg storageService
```

---

## ルート1: SiteWise Publisher（詳細）

```mermaid
sequenceDiagram
    participant Device as 産業デバイス<br/>(OPC-UA/Modbus)
    participant Collector as Data Collector<br/>(SiteWise Collector)
    participant Processor as SiteWise Processor<br/>(エッジ処理)
    participant Publisher as SiteWise Publisher<br/>(aws.iot.SiteWiseEdgePublisher)
    participant API as SiteWise API<br/>(BatchPutAssetPropertyValue)
    participant SiteWise as AWS IoT SiteWise<br/>(時系列データストア)
    
    Device->>Collector: データ収集<br/>(1秒間隔)
    Collector->>Processor: 生データ転送
    Processor->>Processor: 変換・集約<br/>メトリクス計算
    Processor->>Publisher: TQV形式データ
    
    Note over Publisher: ローカルバッファリング<br/>接続断時も保持
    
    Publisher->>API: HTTPS POST<br/>X.509証明書認証<br/>TLS 1.2+暗号化
    
    alt 送信成功
        API->>SiteWise: データ保存
        SiteWise-->>Publisher: 200 OK
    else 送信失敗
        API-->>Publisher: エラー
        Note over Publisher: 自動リトライ<br/>(最大5分間隔)
    end
    
    Note over SiteWise: ホット/ウォーム/コールド<br/>3階層ストレージ
```

---

## ルート2: Stream Manager（詳細）

```mermaid
graph LR
    subgraph Edge["Greengrass Edge Device"]
        Custom["Custom Component<br/>(Python/Java/Node.js)"]
        SMClient["StreamManagerClient"]
        SM["Stream Manager<br/>Component"]
        
        subgraph Storage["Local Storage"]
            Buffer["Buffer<br/>(永続化)"]
            Config["Stream Config<br/>- Priority<br/>- Retention<br/>- Export Policy"]
        end
        
        Custom -->|"create_stream()<br/>append_message()"| SMClient
        SMClient --> SM
        SM --> Storage
    end
    
    subgraph Exports["Export Configurations"]
        Exp1["IoTAnalyticsConfig<br/>- Channel Name<br/>- Batch Size<br/>- Priority"]
        Exp2["KinesisConfig<br/>- Stream Name<br/>- Batch Interval"]
        Exp3["IoTSiteWiseConfig<br/>- Batch Settings"]
        Exp4["S3ExportTaskExecutorConfig<br/>- Bucket<br/>- Key Pattern"]
    end
    
    SM --> Exports
    
    subgraph Cloud["AWS Cloud"]
        IoTA["IoT Analytics<br/>Channel"]
        Kinesis["Kinesis<br/>Data Stream"]
        SiteWise["IoT SiteWise<br/>Asset Properties"]
        S3["S3<br/>Bucket"]
    end
    
    Exp1 ==>|"BatchPutMessage"| IoTA
    Exp2 ==>|"PutRecords"| Kinesis
    Exp3 ==>|"BatchPutAssetPropertyValue"| SiteWise
    Exp4 ==>|"PutObject"| S3
    
    style Custom fill:#FF9900,color:#fff
    style SM fill:#FF9900,color:#fff
    style SMClient fill:#4A90E2,color:#fff
    style Storage fill:#FFE6CC
    style Exports fill:#E8F4F8
    style Cloud fill:#D6EAF8
```

---

## ルート3: Firehose Component → Iceberg（詳細）

```mermaid
graph TB
    subgraph Edge["Greengrass Edge"]
        Sensor["センサーデータ<br/>収集"]
        Lambda["Lambda Function<br/>or Custom Component"]
        Topic["MQTT Topic<br/>kinesisfirehose/message"]
        FHComp["Firehose Component<br/>aws.greengrass.KinesisFirehose"]
        
        Sensor --> Lambda
        Lambda -->|"JSON Publish"| Topic
        Topic --> FHComp
    end
    
    subgraph Firehose["Amazon Data Firehose"]
        Stream["Delivery Stream"]
        
        subgraph Transform["データ変換 (オプション)"]
            TransLambda["Lambda Function<br/>変換・エンリッチメント"]
        end
        
        subgraph Buffer["バッファリング"]
            Size["サイズ: 1-128 MB"]
            Time["時間: 60-900秒"]
        end
        
        Stream --> Transform
        Stream --> Buffer
    end
    
    subgraph Destinations["配信先"]
        S3Obj["S3 Objects<br/>(JSON/Parquet/ORC)"]
        Iceberg["S3 Tables<br/>(Apache Iceberg)"]
        Redshift["Redshift<br/>(データウェアハウス)"]
        OpenSearch["OpenSearch<br/>(検索・分析)"]
    end
    
    FHComp ==>|"PutRecord<br/>PutRecordBatch"| Stream
    Buffer --> S3Obj
    Buffer --> Iceberg
    Buffer --> Redshift
    Buffer --> OpenSearch
    
    subgraph IcebergFeatures["Iceberg特徴"]
        F1["✓ スキーマ進化"]
        F2["✓ ACIDトランザクション"]
        F3["✓ タイムトラベル"]
        F4["✓ パーティション最適化"]
    end
    
    Iceberg -.-> IcebergFeatures
    
    subgraph Analytics["分析"]
        Athena["Amazon Athena<br/>SQLクエリ"]
        Glue["AWS Glue<br/>カタログ・ETL"]
    end
    
    Iceberg --> Athena
    Iceberg --> Glue
    
    style FHComp fill:#FF9900,color:#fff
    style Stream fill:#527FFF,color:#fff
    style Iceberg fill:#3B8E57,color:#fff
    style IcebergFeatures fill:#E8F4F8
```

---

## ルート4: IoT Core Rules Engine（詳細）

```mermaid
graph TB
    subgraph Edge["Greengrass Edge"]
        Collector["Data Collector"]
        Custom["Custom Component"]
        MQTT["MQTT Client<br/>(IoT Core SDK)"]
        
        Collector --> Custom
        Custom -->|"Publish"| MQTT
    end
    
    subgraph IoTCore["AWS IoT Core"]
        Broker["MQTT Broker"]
        
        subgraph Rules["Rules Engine"]
            Rule1["Rule 1<br/>SELECT * FROM 'sensor/+/data'<br/>WHERE temp > 50"]
            Rule2["Rule 2<br/>SELECT *, temp*9/5+32 AS temp_f<br/>FROM 'sensor/+/data'"]
            Rule3["Rule 3 (Basic Ingest)<br/>$aws/rules/MyRule/sensor/data"]
        end
        
        Broker --> Rules
    end
    
    MQTT ==>|"MQTT Publish<br/>TLS/X.509"| Broker
    
    subgraph Actions["Rules Actions"]
        direction TB
        
        subgraph Primary["主要アクション"]
            A1["iotSiteWise<br/>BatchPutAssetPropertyValue"]
            A2["kinesis<br/>PutRecord"]
            A3["firehose<br/>PutRecord"]
            A4["lambda<br/>InvokeFunction"]
        end
        
        subgraph Secondary["その他アクション"]
            A5["dynamoDBv2<br/>PutItem"]
            A6["s3<br/>PutObject"]
            A7["sns<br/>Publish"]
            A8["sqs<br/>SendMessage"]
            A9["timestream<br/>WriteRecords"]
        end
    end
    
    Rules --> Actions
    
    subgraph Services["AWS Services"]
        SW["IoT SiteWise"]
        KDS["Kinesis Data Streams"]
        FH["Data Firehose"]
        Lam["Lambda"]
        DDB["DynamoDB"]
        S3["S3"]
        SNS["SNS"]
        SQS["SQS"]
        TS["Timestream"]
    end
    
    A1 --> SW
    A2 --> KDS
    A3 --> FH
    A4 --> Lam
    A5 --> DDB
    A6 --> S3
    A7 --> SNS
    A8 --> SQS
    A9 --> TS
    
    subgraph Cost["コスト最適化"]
        BasicIngest["Basic Ingest<br/>$aws/rules/プレフィックス使用<br/>メッセージング料金なし"]
    end
    
    Rule3 -.->|"コスト削減"| BasicIngest
    
    style Custom fill:#FF9900,color:#fff
    style Rules fill:#4A90E2
    style Actions fill:#E8F4F8
    style Cost fill:#D5F4E6
```

---

## ルート5: カスタムコンポーネント（詳細）

```mermaid
graph TB
    subgraph Edge["Greengrass Edge Device"]
        Data["センサーデータ<br/>収集"]
        
        subgraph Component["Custom Component"]
            Code["Python/Java/Node.js<br/>カスタムコード"]
            
            subgraph Logic["ビジネスロジック"]
                L1["データ変換"]
                L2["集約・フィルタリング"]
                L3["異常検知"]
                L4["ルーティング判定"]
            end
            
            Code --> Logic
        end
        
        subgraph SDKs["AWS SDK"]
            Boto3["Boto3 (Python)"]
            JavaSDK["AWS SDK for Java"]
            NodeSDK["AWS SDK for JavaScript"]
            GoSDK["AWS SDK for Go"]
        end
        
        Data --> Component
        Logic --> SDKs
    end
    
    subgraph Auth["認証・権限"]
        Role["Greengrass Device Role<br/>(IAM)"]
        Cert["X.509証明書"]
        Token["Token Exchange Service"]
        
        SDKs --> Token
        Token --> Role
        Token --> Cert
    end
    
    subgraph Services["AWS Services (200+)"]
        direction TB
        
        subgraph DB["データベース"]
            DDB["DynamoDB<br/>NoSQL"]
            RDS["RDS<br/>リレーショナル"]
            TS["Timestream<br/>時系列"]
            Neptune["Neptune<br/>グラフ"]
        end
        
        subgraph Storage["ストレージ"]
            S3["S3<br/>オブジェクト"]
            EFS["EFS<br/>ファイル"]
            Glacier["Glacier<br/>アーカイブ"]
        end
        
        subgraph Compute["コンピュート"]
            Lambda["Lambda<br/>サーバーレス"]
            ECS["ECS<br/>コンテナ"]
            Batch["Batch<br/>バッチ処理"]
        end
        
        subgraph Analytics["分析"]
            Athena["Athena<br/>SQLクエリ"]
            EMR["EMR<br/>ビッグデータ"]
            Kinesis["Kinesis<br/>ストリーム"]
        end
        
        subgraph AI["AI/ML"]
            SageMaker["SageMaker<br/>機械学習"]
            Rekognition["Rekognition<br/>画像認識"]
            Comprehend["Comprehend<br/>自然言語"]
        end
        
        subgraph Integration["統合"]
            SNS["SNS<br/>通知"]
            SQS["SQS<br/>キュー"]
            EventBridge["EventBridge<br/>イベント"]
            StepFunctions["Step Functions<br/>ワークフロー"]
        end
    end
    
    SDKs ==>|"API Calls"| Services
    
    subgraph Example["実装例"]
        Ex1["並列書き込み<br/>(ThreadPoolExecutor)"]
        Ex2["条件分岐<br/>(if/else)"]
        Ex3["エラーハンドリング<br/>(try/except)"]
        Ex4["リトライロジック<br/>(backoff)"]
    end
    
    Code -.-> Example
    
    style Component fill:#FF9900,color:#fff
    style SDKs fill:#4A90E2
    style Auth fill:#FFE6CC
    style Services fill:#E8F4F8
```

---

## 比較: 全ルート一覧（簡略版）

```mermaid
graph LR
    subgraph Edge["🔧 Edge"]
        R1["ルート1<br/>SiteWise<br/>Publisher"]
        R2["ルート2<br/>Stream<br/>Manager"]
        R3["ルート3<br/>Firehose<br/>Component"]
        R4["ルート4<br/>IoT Core<br/>Rules"]
        R5["ルート5<br/>Custom<br/>Component"]
        R6["ルート6<br/>Built-in<br/>Components"]
    end
    
    subgraph Cloud["☁️ Cloud"]
        SW["SiteWise"]
        Multi["Multiple<br/>Services"]
        DL["Data Lake<br/>(Iceberg)"]
        Rule["Rule-based<br/>Routing"]
        Any["Any AWS<br/>Service"]
        Specific["CloudWatch<br/>SNS etc."]
    end
    
    R1 ==>|"専用・推奨"| SW
    R2 ==>|"柔軟・汎用"| Multi
    R3 ==>|"大容量"| DL
    R4 ==>|"イベント駆動"| Rule
    R5 ==>|"完全カスタム"| Any
    R6 ==>|"特定用途"| Specific
    
    style R1 fill:#90EE90
    style R2 fill:#87CEEB
    style R3 fill:#FFD700
    style R4 fill:#FFA07A
    style R5 fill:#DDA0DD
    style R6 fill:#F0E68C
```

---

## ユースケース別推奨ルート

```mermaid
graph TD
    Start["データ送信要件"]
    
    Start --> Q1{"SiteWise専用?"}
    Q1 -->|"Yes"| R1["✅ ルート1<br/>SiteWise Publisher<br/><br/>最もシンプル<br/>推奨パターン"]
    
    Q1 -->|"No"| Q2{"複数サービス?"}
    Q2 -->|"Yes"| Q3{"バッファリング<br/>必要?"}
    Q3 -->|"Yes"| R2["✅ ルート2<br/>Stream Manager<br/><br/>柔軟性高い<br/>自動管理"]
    Q3 -->|"No"| R4["✅ ルート4<br/>IoT Core Rules<br/><br/>ルールベース<br/>イベント駆動"]
    
    Q2 -->|"No"| Q4{"データレイク?"}
    Q4 -->|"Yes"| R3["✅ ルート3<br/>Firehose<br/><br/>大容量対応<br/>Iceberg形式"]
    
    Q4 -->|"No"| Q5{"完全カスタム<br/>必要?"}
    Q5 -->|"Yes"| R5["✅ ルート5<br/>Custom Component<br/><br/>完全な柔軟性<br/>高保守コスト"]
    Q5 -->|"No"| R6["✅ ルート6<br/>Built-in<br/><br/>特定サービス<br/>統合"]
    
    style R1 fill:#90EE90,stroke:#2E8B57,stroke-width:3px
    style R2 fill:#87CEEB,stroke:#4682B4,stroke-width:3px
    style R3 fill:#FFD700,stroke:#DAA520,stroke-width:3px
    style R4 fill:#FFA07A,stroke:#FF6347,stroke-width:3px
    style R5 fill:#DDA0DD,stroke:#9370DB,stroke-width:3px
    style R6 fill:#F0E68C,stroke:#BDB76B,stroke-width:3px
```

---

## ハイブリッド構成例

```mermaid
graph TB
    subgraph Edge["Greengrass Edge Device"]
        Sensors["産業センサー群<br/>(OPC-UA/Modbus)"]
        Collector["Data Collector"]
        
        Sensors --> Collector
    end
    
    subgraph Processing["エッジ処理"]
        Processor["SiteWise Processor<br/>変換・集約"]
        
        Collector --> Processor
    end
    
    subgraph Routing["データルーティング"]
        Publisher["SiteWise Publisher<br/>(ルート1)"]
        StreamMgr["Stream Manager<br/>(ルート2)"]
        Firehose["Firehose Component<br/>(ルート3)"]
        
        Processor --> Publisher
        Processor --> StreamMgr
        Processor --> Firehose
    end
    
    subgraph Cloud["AWS Cloud"]
        subgraph RealTime["リアルタイム層"]
            SW["IoT SiteWise<br/>ダッシュボード<br/>アラート"]
            Kinesis["Kinesis<br/>ストリーム分析"]
        end
        
        subgraph Analytics["分析層"]
            TS["Timestream<br/>時系列クエリ"]
            IoTA["IoT Analytics<br/>高度な分析"]
        end
        
        subgraph Storage["ストレージ層"]
            S3Hot["S3 (ホット)<br/>最近のデータ"]
            Iceberg["S3 Tables (Iceberg)<br/>長期保存<br/>ACID対応"]
        end
    end
    
    Publisher ==>|"リアルタイム監視"| SW
    StreamMgr ==>|"ストリーム処理"| Kinesis
    StreamMgr ==>|"時系列分析"| TS
    StreamMgr ==>|"高度な分析"| IoTA
    Firehose ==>|"最近のデータ"| S3Hot
    Firehose ==>|"長期保存"| Iceberg
    
    subgraph Benefits["構成の利点"]
        B1["✓ リアルタイム監視"]
        B2["✓ ストリーム分析"]
        B3["✓ 長期保存・ACID"]
        B4["✓ 柔軟なクエリ"]
    end
    
    Cloud -.-> Benefits
    
    style Processing fill:#FFE6CC
    style Routing fill:#FF9900,color:#fff
    style RealTime fill:#90EE90
    style Analytics fill:#87CEEB
    style Storage fill:#FFD700
    style Benefits fill:#E8F4F8
```
