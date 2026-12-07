# YMH421 Büyük Veri Analitiği: Apache Spark ile Illicit Bitcoin İşlem Analizi

Beş aşamanın tamamı **Elliptic++** veri seti üzerinde yürütülüyor. Veri seti Bitcoin işlem grafını (203.769 işlem, 234.355 BTC akışı, 49 zaman adımı) ve cüzdan grafını (822.942 adres, 2.87M adres-adres kenarı) içeriyor; işlemler illicit, licit veya unknown olarak etiketli.

| # | Aşama | Notebook | Spark bileşeni | Özet bulgu |
|---|---|---|---|---|
| 1 | Ön işleme + MapReduce | `01_preprocessing_mapreduce.ipynb` | DataFrame, **RDD** (`flatMap`, `reduceByKey`) | Cüzdan tablosunun %27'si kopya satır; 965 işlemde 17 özellik birlikte eksik; `reduceByKey` ve `groupByKey` shuffle farkı anahtar kardinalitesine bağlı |
| 2 | Makine öğrenmesi | `02_mllib_classification.ipynb` | **MLlib** (Pipeline, RF, LR, Imputer) | Zamansal bölmede illicit F1 = 0.82; 43. adımdan sonra 0.03'e düşüyor (concept drift); aynı oranda rastgele bölme skoru +0.12 şişiriyor |
| 3 | Gerçek zamanlı akış | `03_structured_streaming.ipynb` + `streaming/producer.py` | **Structured Streaming** + **Kafka** | Canlı skorlama, olay zamanı pencereleri ve watermark, exactly-once file sink, checkpoint kurtarma |
| 4 | SQL analizi | `04_spark_sql.ipynb` | **Spark SQL** (7 sorgu, JOIN, CTE, window) | Illicit -> illicit homofilisi taban oranın 5 katı; cüzdan etiketleri işlem etiketlerinden deterministik türetilmiş |
| 5 | Graf analizi | `05_graphframes.ipynb` | **GraphFrames** (degree, CC, PageRank, motif) | Illicit -> illicit zincirinde üçüncü halkanın illicit olma olasılığı yol bazında 24.5 kat, tekil hedef düğüm bazında 14.9 kat; adres grafı scale-free |

```
                 +------------------------ data/raw (CSV, 1.6 GB) ------------------------+
                 v                                                                        |
  01  ön işleme + MapReduce --> data/processed (Parquet, ~500 MB) --+--> 02 MLlib --> models/rf_illicit
                                                                    +--> 04 Spark SQL           |
                                                                    +--> 05 GraphFrames         |
                                                                    |                           v
  streaming/producer.py --JSON--> Kafka "btc-tx" --> 03 Structured Streaming (feature store join + model)
                                                                    +--> data/stream_out/alerts (Parquet)
```

---

## 1. Kurulum

### Docker (önerilen)

Gereksinimler: Docker Engine / Desktop (Compose v2) ve en az 8 GB RAM.

```bash
# 1) Veriyi indir (~1.6 GB, SHA-256 doğrulamalı)
./scripts/download_data.sh

# 2) Kafka (KRaft) ve JupyterLab/Spark konteynerlerini başlat
docker compose up -d --build

# 3) Tarayıcıdan aç
#    JupyterLab : http://localhost:8888
#    Spark UI   : http://localhost:4040  (her açık notebook sonraki portu alır: 4041, 4042...)
```

GraphFrames ve Kafka JVM bağımlılıkları Docker build sırasında indirildiği için sunumda internet bağlantısı gerekmez. Bellek ayarı gerekirse `SPARK_DRIVER_MEMORY=4g docker compose up -d` şeklinde değiştirilebilir (varsayılan 6g).

### Docker'sız kurulum (veya NixOS)

Python 3.11-3.13 ve Java 17 (21 ile de test edildi) gerekir.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./scripts/download_data.sh

# Kafka (KRaft, ZooKeeper'sız): https://kafka.apache.org/downloads
bin/kafka-storage.sh format --standalone -t "$(bin/kafka-storage.sh random-uuid)" -c config/server.properties
bin/kafka-server-start.sh config/server.properties

# Ayrı terminalde:
export KAFKA_BOOTSTRAP=localhost:9092
jupyter lab
```

NixOS üzerinde `flake.nix` ile `nix develop` kabuğuna girip `kafka-up` / `kafka-down` komutlarıyla yerel Kafka (KRaft) doğrudan başlatılabilir.

## 2. Çalıştırma sırası

| Sıra | Notebook | Ürettiği çıktı | Süre* |
|---|---|---|---|
| 1 | `01_preprocessing_mapreduce` | `data/processed/*` | ~5 dk |
| 2 | `02_mllib_classification` | `models/rf_illicit` | ~6 dk |
| 3 | `03_structured_streaming` | `data/stream_out/alerts` | demo süresi |
| 4 | `04_spark_sql` | - | ~3 dk |
| 5 | `05_graphframes` | - | ~5 dk |

\* Süreler 2 çekirdek / 8 GB RAM ortamında ölçüldü; daha yüksek çekirdek sayısında çok daha kısa sürer. 4 ve 5 numaralı notebook'lar 1'den sonra herhangi bir sırada çalışır. Her notebook kendi `SparkSession` nesnesini açıp sonunda kapatır; bellek sıkışmaması için aynı anda tek notebook çalıştırın.

## 3. Canlı streaming demosu

1. **JupyterLab:** `03_structured_streaming.ipynb` dosyasını 4. bölümdeki "Canlı pano" hücresine kadar çalıştırın (topic sıfırlanır, iki sorgu başlar).
2. **Terminal:** Producer'ı başlatın:
```bash
docker compose exec jupyter python streaming/producer.py --from-step 40 --rate 300 --step-pause 3
```
3. **Canlı pano:** Pano hücresini çalıştırın. Her 5 saniyede bir sorgu hızları, watermark tarafından atılan kayıtlar, son alarmlar, 30 saniyelik olay zamanı pencereleri ve adım bazlı model metrikleri yenilenir. `--from-step 40` ile başlatıldığında 43. adımdaki düşüş birkaç dakika içinde görünür.

Producer seçenekleri: `--rate` (mesaj/sn), `--from-step` / `--to-step`, `--late-ratio` (varsayılan 0.02), `--late-seconds` (varsayılan 150 sn, watermark 60 sn), `--limit`.

Host makineden Docker Kafka'ya bağlanmak için `--bootstrap localhost:9094` verin. Producer'ı notebook içinden otomatik başlatmak için `DEMO_EMBEDDED_PRODUCER=1` kullanın.

Kafka mesajlarını terminalden görmek için:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic btc-tx --max-messages 5
```

## 4. Sürümler

| Bileşen | Sürüm | Not |
|---|---|---|
| Apache Spark / PySpark | 3.5.8 | 3.5 hattı; Scala 2.12 |
| GraphFrames | 0.12.3 | JVM: `io.graphframes:graphframes-spark3_2.12:0.12.3`, Python: `graphframes-py==0.12.3` |
| Spark-Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.8` | Spark sürümüyle aynı olmalı |
| Apache Kafka | 4.3.2 (KRaft) | `apache/kafka` imajı |
| Python | 3.12 (Docker), 3.13 ile test edildi | |
| Java | OpenJDK 17 (Docker), 21 ile test edildi | |

JVM paket koordinatları `common/spark_utils.py` içindeki `PACKAGES` listesinde tanımlı.

## 5. Proje yapısı

```
├── notebooks/                    5 aşama (kayıtlı çıktılarıyla)
├── streaming/producer.py         Kafka producer (test adımlarını canlı akış gibi oynatır)
├── common/spark_utils.py         SparkSession, yollar, sürüm sabitleri, shuffle metrikleri
├── scripts/download_data.sh      veri indirme ve SHA-256 doğrulama
├── Dockerfile, docker-compose.yml, requirements.txt, flake.nix
├── data/raw/                     ham CSV dosyaları (git'e eklenmez)
├── data/processed/               Aşama 1 Parquet çıktıları
├── data/stream_out/              Aşama 3 alarm Parquet çıktıları
├── models/                       Aşama 2 modeli ve metadata
└── checkpoints/                  streaming ve graf checkpoint dizinleri
```

## 6. Sorun giderme

| Belirti | Neden / çözüm |
|---|---|
| `ClassNotFoundException: org.graphframes...` | JVM paketi ile PySpark sürümü uyumsuz. `common/spark_utils.py` içindeki `PACKAGES` sürümünü kontrol edin. |
| `Failed to find data source: kafka` | `spark-sql-kafka` paketi yüklenmemiş veya sürüm farklı. İlk çalıştırmada Maven erişimi gerekir; Docker imajında hazır gelir. |
| Streaming veri almıyor | Producer çalışıyor mu ve `KAFKA_BOOTSTRAP` doğru mu kontrol edin (Docker içi `kafka:9092`, host `localhost:9094`). |
| `This query does not support recovering from checkpoint` | Notebook 03'ün ilk hücresi checkpoint klasörünü temizler; hücreleri baştan çalıştırın. |
| `OutOfMemoryError` / kernel kapanıyor | `SPARK_DRIVER_MEMORY` değerini artırın ve aynı anda tek notebook çalıştırın. |
| İndirmede SHA uyuşmazlığı | GitHub LFS kotası dolmuş olabilir. Veriyi [EllipticPlusPlus](https://github.com/git-disl/EllipticPlusPlus) Google Drive bağlantısından indirip doğrudan `data/raw/` altına koyun. |

## 7. Yönerge ile eşleşme

| Yönerge maddesi | Nerede |
|---|---|
| Veri yükleme, eksik/hatalı veri, tekrar, tip, filtre, dönüşüm, ölçekleme ve etkileri | `01` (Bölüm 1-2.5, önce/sonra tabloları) |
| RDD ile `map` / `flatMap` / `reduceByKey`, Map ve Reduce açıklamaları | `01` (MR-1..MR-4) |
| MLlib ile model, özellik hazırlama, değerlendirme metrikleri ve yorum | `02` (scikit-learn kullanılmadı) |
| Producer -> message broker -> Structured Streaming; filtreleme, dönüşüm, toplulaştırma | `03` + `streaming/producer.py` |
| Temp view üzerinde en az 5 sorgu (SELECT/WHERE/GROUP BY/ORDER BY/JOIN/fonksiyonlar) | `04` (7 sorgu + `EXPLAIN`) |
| GraphFrames ile düğüm/kenar tanımı ve graf algoritmaları | `05` (degree, connected components, PageRank, motif) |
| Kütüphane, bağımlılık ve sürümler | Bu dosya (Bölüm 4), `requirements.txt`, `Dockerfile` |

## Kaynaklar

- Elmougy, Y. & Liu, L. (2023). *Demystifying Fraudulent Transactions and Illicit Nodes in the Bitcoin Network for Financial Forensics.* KDD '23. https://github.com/git-disl/EllipticPlusPlus
- Weber, M. et al. (2019). *Anti-Money Laundering in Bitcoin: Experimenting with Graph Convolutional Networks for Financial Forensics.* KDD '19 Workshop on Anomaly Detection in Finance. arXiv:1908.02591
- Apache Spark 3.5 dokümantasyonu (Structured Streaming, Kafka Integration, MLlib, Spark SQL)
- GraphFrames dokümantasyonu: https://graphframes.io
- Apache Kafka dokümantasyonu (KRaft)
