# YMH421 Büyük Veri Analitiği: Apache Spark ile Illicit Bitcoin İşlem Analizi

Beş aşamanın tamamı **Elliptic++** veri seti üzerinde yürütülüyor. Veri seti Bitcoin işlem grafını (203.769 işlem, 234.355 BTC akışı, 49 zaman adımı) ve cüzdan (adres) özelliklerini içeriyor; işlemler illicit, licit veya unknown olarak etiketli.

| # | Aşama | Notebook | Spark bileşeni | Özet bulgu |
|---|---|---|---|---|
| 1 | Ön işleme + MapReduce | `01_preprocessing_mapreduce.ipynb` | DataFrame, **RDD** (`flatMap`, `reduceByKey`) | Cüzdan tablosunun %27'si kopya satır; 965 işlemde 17 özellik birlikte eksik; MapReduce ile hesaplanan dereceler veri setiyle %100 örtüşüyor |
| 2 | Makine öğrenmesi | `02_mllib_classification.ipynb` | **MLlib** (Pipeline, Imputer, StandardScaler, RF, LR) | Zamansal bölmede Random Forest illicit F1 = 0.82 (LR 0.39); 43. adımdan sonra 0.03'e düşüyor (concept drift) |
| 3 | Gerçek zamanlı akış | `03_structured_streaming.ipynb` + `streaming/producer.py` | **Structured Streaming** + **Kafka** | Canlı skorlama, filtreleme ve 30 sn pencereli toplulaştırma; alarm oranı 43. adımda %7.6'dan %2.4'e düşüyor |
| 4 | SQL analizi | `04_spark_sql.ipynb` | **Spark SQL** (5 analiz sorusu, JOIN, CTE, window) | Illicit -> illicit homofilisi taban oranın 5 katı; 43. adımdan sonra illicit işlemlerin profili değişiyor |
| 5 | Graf analizi | `05_graphframes.ipynb` | **GraphFrames** (degree, CC, PageRank, motif) | Illicit -> illicit zincirinde üçüncü halkanın illicit olma olasılığı 0.835 (taban oranın 24.6 katı); her bağlı bileşen tek bir zaman adımı |

```
                 +--------------------------- data/raw (4 CSV) ---------------------------+
                 v                                                                        |
  01  ön işleme + MapReduce --> data/processed (Parquet, ~130 MB) --+--> 02 MLlib --> models/rf_illicit
                                                                    +--> 04 Spark SQL           |
                                                                    +--> 05 GraphFrames         |
                                                                    |                           v
  streaming/producer.py --JSON--> Kafka "btc-tx" --> 03 Structured Streaming (statik tablo join + model)
```

---

## 1. Kurulum

### Docker (önerilen)

Gereksinimler: Docker Engine / Desktop (Compose v2) ve en az 8 GB RAM.

```bash
# 1) Veriyi indir (4 CSV dosyası, SHA-256 doğrulamalı)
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
| 1 | `01_preprocessing_mapreduce` | `data/processed/*` | ~1 dk |
| 2 | `02_mllib_classification` | `models/rf_illicit` | ~1 dk |
| 3 | `03_structured_streaming` | - (memory tabloları) | demo süresi (varsayılan 230 sn) |
| 4 | `04_spark_sql` | - | ~20 sn |
| 5 | `05_graphframes` | - | ~35 sn |

\* Süreler 16 iş parçacıklı geliştirme ortamında ölçüldü; düşük çekirdekli kurulumlarda daha uzun sürebilir. 4 ve 5 numaralı notebook'lar 1'den sonra herhangi bir sırada çalışır. Her notebook kendi `SparkSession` nesnesini açıp sonunda kapatır; bellek sıkışmaması için aynı anda tek notebook çalıştırın.

## 3. Canlı streaming demosu

1. **JupyterLab:** `03_structured_streaming.ipynb` dosyasını 4. bölümdeki "Canlı pano" hücresine kadar çalıştırın (iki streaming sorgusu başlar ve Kafka'yı dinler).
2. **Terminal:** Producer'ı başlatın:
```bash
docker compose exec jupyter python streaming/producer.py --from-step 40 --rate 300 --step-pause 3
```
3. **Canlı pano:** Pano hücresini çalıştırın. Her 5 saniyede bir son batch bilgisi, 30 saniyelik pencere x zaman adımı tablosu ve son alarmlar yenilenir. `--from-step 40` ile başlatıldığında 43. adımdaki alarm oranı düşüşü birkaç dakika içinde görünür.

Producer seçenekleri: `--rate` (mesaj/sn), `--from-step` / `--to-step`, `--step-pause` (adımlar arası bekleme), `--limit`. Daha kısa canlı demo için `--from-step 40 --rate 600 --step-pause 2` (~100 sn) kullanılabilir.

Host makineden Docker Kafka'ya bağlanmak için `--bootstrap localhost:9094` verin.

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
├── common/spark_utils.py         SparkSession, yollar, sürüm sabitleri
├── scripts/download_data.sh      veri indirme ve SHA-256 doğrulama
├── Dockerfile, docker-compose.yml, requirements.txt, flake.nix
├── data/raw/                     ham CSV dosyaları (git'e eklenmez)
├── data/processed/               Aşama 1 Parquet çıktıları
├── models/                       Aşama 2 modeli ve metadata
└── checkpoints/                  GraphFrames checkpoint dizini
```

## 6. Sorun giderme

| Belirti | Neden / çözüm |
|---|---|
| `ClassNotFoundException: org.graphframes...` | JVM paketi ile PySpark sürümü uyumsuz. `common/spark_utils.py` içindeki `PACKAGES` sürümünü kontrol edin. |
| `Failed to find data source: kafka` | `spark-sql-kafka` paketi yüklenmemiş veya sürüm farklı. İlk çalıştırmada Maven erişimi gerekir; Docker imajında hazır gelir. |
| Streaming veri almıyor | Producer çalışıyor mu ve `KAFKA_BOOTSTRAP` doğru mu kontrol edin (Docker içi `kafka:9092`, host `localhost:9094`). |
| `OutOfMemoryError` / kernel kapanıyor | `SPARK_DRIVER_MEMORY` değerini artırın ve aynı anda tek notebook çalıştırın. |
| İndirmede SHA uyuşmazlığı | GitHub LFS kotası dolmuş olabilir. Veriyi [EllipticPlusPlus](https://github.com/git-disl/EllipticPlusPlus) Google Drive bağlantısından indirip doğrudan `data/raw/` altına koyun. |

## 7. Yönerge ile eşleşme

| Yönerge maddesi | Nerede |
|---|---|
| Veri yükleme, eksik/hatalı veri, tekrar, tip, filtre, dönüşüm, ölçekleme ve etkileri | `01` (Bölüm 1-2.5, önce/sonra tabloları) |
| RDD ile `map` / `flatMap` / `reduceByKey`, Map ve Reduce açıklamaları | `01` (MR-1: degree, MR-2: zaman adımı x sınıf sayımı) |
| MLlib ile model, özellik hazırlama, değerlendirme metrikleri ve yorum | `02` (RF + LR, precision/recall/F1/accuracy/AUC-PR; scikit-learn kullanılmadı) |
| Producer -> message broker -> Structured Streaming; filtreleme, dönüşüm, toplulaştırma | `03` + `streaming/producer.py` (filtre: alarm sorgusu, dönüşüm: `from_json` + özellikler, toplulaştırma: pencere sorgusu) |
| Temp view üzerinde en az 5 sorgu (SELECT/WHERE/GROUP BY/ORDER BY/JOIN/fonksiyonlar) | `04` (S1-S5) |
| GraphFrames ile düğüm/kenar tanımı ve graf algoritmaları | `05` (degree, connected components, PageRank, motif) |
| Kütüphane, bağımlılık ve sürümler | Bu dosya (Bölüm 4), `requirements.txt`, `Dockerfile` |

## Kaynaklar

- Elmougy, Y. & Liu, L. (2023). *Demystifying Fraudulent Transactions and Illicit Nodes in the Bitcoin Network for Financial Forensics.* KDD '23. https://github.com/git-disl/EllipticPlusPlus
- Weber, M. et al. (2019). *Anti-Money Laundering in Bitcoin: Experimenting with Graph Convolutional Networks for Financial Forensics.* KDD '19 Workshop on Anomaly Detection in Finance. arXiv:1908.02591
- Apache Spark 3.5 dokümantasyonu (Structured Streaming, Kafka Integration, MLlib, Spark SQL)
- GraphFrames dokümantasyonu: https://graphframes.io
- Apache Kafka dokümantasyonu (KRaft)
