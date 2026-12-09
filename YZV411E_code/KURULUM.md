# Kendi bilgisayarında kurulum

Bu adımlar kodu kendi bilgisayarında, küçük **poetry** alt kümesiyle (150 MB) çalıştırmak için. Tüm veri
(11,5 GB) en az 24 GB RAM ve uzun süre istiyor. Tüm veri deneyleri cluster'da yapılıyor.

## 1. Ortam
```bash
conda env create -f environment.yml
```
```bash
conda activate bda
```
Bu ortamda Python 3.11, Java 17 ve PySpark 3.5.5 var.

## 2. Veri
Bir veri klasörü aç, örneğin `~/goodreads_data`, ve içine şu üç dosyayı indir:
```bash
mkdir -p ~/goodreads_data && cd ~/goodreads_data
```
```bash
curl -O https://mcauleylab.ucsd.edu/public_datasets/gdrive/goodreads/user_id_map.csv
```
```bash
curl -O https://mcauleylab.ucsd.edu/public_datasets/gdrive/goodreads/book_id_map.csv
```
```bash
curl -O https://mcauleylab.ucsd.edu/public_datasets/gdrive/goodreads/byGenre/goodreads_interactions_poetry.json.gz
```
Veri setinin sayfası: https://cseweb.ucsd.edu/~jmcauley/datasets/goodreads.html. Tüm veri için ayrıca
`goodreads_interactions_dedup.json.gz` dosyası gerekiyor.

## 3. Çalıştırma
Kod klasörüne (içinde `src/` olan klasör) geç ve önce şu değişkenleri ayarla:
```bash
export GOODREADS_DATA=~/goodreads_data SPARK_DRIVER_MEM=4g METRICS_FILE=metrics_test.jsonl
```
- `GOODREADS_DATA`: veri klasörü. Parquet çıktıları da bunun altındaki `parquet/` klasörüne yazılır.
- `SPARK_DRIVER_MEM`: Spark'ın kullanacağı bellek. Laptopuna göre ayarla.
- `METRICS_FILE`: ölçümler `results/metrics_test.jsonl`'e yazılır, asıl `results/metrics.jsonl` değişmez.

Sonra sırayla:
```bash
python src/01_convert_to_parquet.py --input goodreads_interactions_poetry.json.gz --name poetry
```
```bash
python src/04_split_and_popularity.py --name poetry --pct 100
```
```bash
python src/05_als.py --name poetry --pct 100 --rank 8 --iters 2 --blocks 4
```
Son iki komut popülerlik ve ALS için Recall@10 / MAP@10 değerlerini ekrana ve `results/metrics_test.jsonl`'e
yazar. Poetry sonuçları sadece kodun çalıştığını göstermek için; rapordaki sayılar `interactions` verisinden geliyor.

## 4. Raporu yeniden üretmek
```bash
bash report/make_submission.sh
```
Bu komut `results/metrics.jsonl`'den tabloları ve şekli üretir, PDF'i derler (Tectonic gerekir), 2 sayfa sınırını
kontrol eder ve teslim zip'ini hazırlar. Sadece LaTeX tarafını değiştirmek için Overleaf de yeterli.

## 5. Cluster (Dataproc)
`src/dataproc.sh` içindeki `PROJECT` ve `BUCKET` değerleri şu anki Google Cloud projesine ait. Yeni bir projede
bunları değiştir, sonra:
```bash
bash src/dataproc.sh create 4
```
```bash
bash src/dataproc.sh submit 4 05_als.py --pct 10 --blocks 16
```
```bash
bash src/dataproc.sh delete 4
```
Cluster'lar 20 dakika boşta kalınca kendiliğinden silinir, ama işin bitince `delete` komutunu çalıştırmayı unutma.
Bir cluster sonucuna ancak log'da `spark master: yarn` yazıyorsa güven.
