# Goodreads Kitap Önerisi: Proje Özeti ve Durum

*YZV411E Big Data Analytics · Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan · Son güncelleme: 28 Kasım 2026*

Progress report: [report/progress_report.pdf](report/progress_report.pdf) · Teslim: **1 Aralık, 23:59 (Ninova)**

---

## 1. Konumuz
Goodreads kullanıcılarının bir sonraki hangi kitabı rafına ekleyeceğini tahmin eden, Apache Spark ile çalışan bir
öneri sistemi kuruyoruz. Projenin odağı modelin kendisinden çok **büyük veri tarafı**. Veriyi tek makinede
zorlayan üç nokta var; her birini Spark ile çözüp kazancı ölçüyoruz:

| Darboğaz | Sorun | Çözümümüz | Durum |
|---|---|---|---|
| Okuma | 11,5 GB'lık gzip dosyası bölünemiyor, tek çekirdekle okunuyor | Parquet'e dönüştürmek | ✅ Ölçüldü |
| Eğitim | ALS yüz milyonlarca satırda çok zaman ve bellek istiyor | Dağıtık ALS, Google Cloud Dataproc cluster | ✅ Ölçüldü |
| Skorlama | Her kullanıcıya milyonlarca kitabın puanını hesaplamak | LSH ile yaklaşık top-10 | 🔄 Üzerinde çalışılıyor |

**Veri:** UCSD Goodreads veri seti. 228,6 milyon rafa ekleme, 876 bin kullanıcı ve 2,36 milyon kitap var. Ana
dosya `goodreads_interactions_dedup.json.gz`; tarih bilgisi olan tek dosya bu.

---

## 2. Kurulum
- **Laptop:** Apple M4 (10 çekirdek, 24 GB RAM), PySpark 3.5.5, conda ortamı `bda` (Python 3.11, Java 17).
- **Bulut:** Google Cloud Dataproc 2.2, `n2-standard-4` makineler (4 vCPU, 16 GB RAM, yerel SSD), europe-west1
  bölgesi. Veri Cloud Storage'da duruyor. Kota (32 vCPU, 8 IP) deneylerden önce kontrol edildi.
- **Veri indirme:** `src/00_fetch_raw.py`, dosyaları UCSD'nin sitesinden doğrudan Cloud Storage'a indiriyor
  (16 paralel bağlantı, yaklaşık 10 dakika).
- **Ölçümler:** Her deneyin süresi ve en yüksek RAM kullanımı `results/metrics.jsonl` dosyasına yazılıyor.
  Cluster'da ayrıca her executor'ın en yüksek bellek kullanımı da kaydediliyor. Rapordaki tablolar bu dosyadan
  otomatik üretiliyor.

---

## 3. Yapılan deneyler ve sonuçlar

### E1 – gzip JSON → Parquet dönüşümü
Şema elle verildi, review metinleri atıldı, tarihler dönüştürüldü, metin ID'ler sayıya çevrildi. Veri
`date_added` yılına göre bölünerek kaydedildi.
- Laptopta **16,3 dakika** sürdü, en fazla 10,2 GB RAM kullandı.
- Boyut **11,49 GB → 5,68 GB** oldu, satır kaybı yok.

### E2 – Okuma hızı: gzip ile Parquet karşılaştırması
| Format | Input partition | Satır sayma | İki sütunlu group-by | En yüksek RAM |
|---|---|---|---|---|
| gzip JSON (1 koşu) | 1 | 207 sn | 260 sn | 2,2 GB |
| Parquet (5 koşu, ortalama) | 85 | 0,74 sn (sadece metadata) | 1,72 ± 0,38 sn | 1,9 GB |

**İki sütunlu group-by sorgusunda Parquet yaklaşık 150 kat hızlı.** Bu oran sadece bu sorgu için geçerli, her
sorguda aynı olmayabilir. Parquet'te satır sayma dosya metadata'sından yapılıyor, gerçek bir tarama değil.
Ölçümler soğuk önbellek koşulları kontrol edilmeden yapıldı.

### E3 – Keşifsel veri analizi (EDA)
Tüm grafikler ve tablolar: [results/eda_interactions/EDA.md](results/eda_interactions/EDA.md)

![Aylık eklemeler ve okunma oranı](results/eda_interactions/fig1_adds_per_month.png)

- 2013'ten beri ayda yaklaşık **3 milyon** yeni ekleme yapılıyor.
- Okunma oranı yıllar içinde %90'dan %31'e düştü. Yani son eklemelerin çoğu henüz okunmamış ("to-read" rafında).

![Mevsimsellik](results/eda_interactions/fig4_season.png)

- 2013'ten beri her yılın en yoğun ayı **Ocak** (yeni yıl okuma hedefleri).

![Yoğunlaşma](results/eda_interactions/fig2_long_tail.png)

- Veri çok dengesiz: Kitapların en popüler %1'i tüm etkileşimlerin **%53'ünü** alıyor.
- Etkileşimlerin %54'ü puansız. Bu yüzden açık puan yerine implicit (örtük) geri bildirim kullanıyoruz.

### E4 – Değerlendirme düzeni ve popülerlik baseline'ı
- **Kesim tarihi:** 1 Eylül 2017. Öncesi eğitim, sonrası test verisi.
- **Test hedefleri:** Kesimden sonra eklenen, kullanıcının rafında daha önce olmayan ve eğitimde görülen kitaplar.
- **Kullanıcı örneklemleri iç içe:** %10 ⊂ %25 ⊂ %100. Seçim, kullanıcı ID'sinin hash'iyle yapılıyor.
- **%10 örneklem:** 22,1 milyon eğitim satırı, 436 bin test kullanıcı–kitap çifti, 28.725 test kullanıcısı.
  Eğitimde geçmişi olmayan 538 kullanıcı (cold-start) ayrıca sayılıyor ve bu değerlendirmeye dahil değil.
- **Metrikler:** Recall@10 ve MAP@10. Her kullanıcı için tüm kitaplar skorlanıyor, en iyi 200'lük kısa liste
  alınıyor, raftaki kitaplar çıkarılıyor ve ilk 10 değerlendiriliyor. Kısa listenin 191'den fazlası rafta ise
  10'dan az öneri kalabilir. `src/07_shortlist_check.py` bunu saydı: ALS'de 28.725 kullanıcının sadece 9'u (%0,03),
  popülerlikte hiçbiri 10'dan az öneri almıyor. Yani kısa liste sonuçları pratikte etkilemiyor.
- **Popülerlik baseline'ı:** Kesimden önceki 2 ayda en çok eklenen kitaplar.

### E5 + E7 – ALS modelleri ve tuning
%10 örneklem, laptop:

| Model | Eğitim | Skorlama | Recall@10 | MAP@10 |
|---|---|---|---|---|
| Popülerlik | – | 6 sn | 0,0100 | 0,0061 |
| Implicit ALS (rank 32) | 63 sn | 525 sn | 0,0091 | 0,0058 |
| Ağırlıklı ALS | 89 sn | 575 sn | 0,0087 | 0,0056 |
| **Ayarlı ALS (rank 128, α = 5)** | 774 sn | 726 sn | **0,0101** | **0,0063** |

- Popülerlik güçlü bir rakip çıktı. Ayarsız ALS onu geçemiyor.
- Okunan, yüksek puanlanan ya da yorumlanan kitaba daha fazla ağırlık vermek şimdilik fayda etmedi. Sinyaller
  sızıntıyı önlemek için sadece `date_updated` kesimden önceyse kullanılıyor. Olası nedenler: ağırlıklar
  ayarlanmadı, yeni eklemelerin çoğu henüz okunmamış, tarih koşulu sinyallerin bir kısmını bastırıyor.
- **Tuning:** Test verisi kullanılmadı, onun yerine bir doğrulama dönemi seçildi (Temmuz–Ağustos 2017). 8 ayar
  denendi; bu tam bir tarama değil. Doğrulama MAP@10'u en yüksek ayar rank 128 oldu (0,0084, popülerlik 0,0081).
  Ama bu ayarın doğrulama Recall@10'u popülerlikten düşük (0,0119'a karşı 0,0122). Testte iki metrikte de
  popülerliğin hafifçe üstünde; fark çok küçük ve anlamlılık testi yapılmadı.
- **Skorlama, eğitimden yaklaşık 8 kat uzun sürüyor.** Süreler sadece hesaplama çekirdeği değil: eğitim süresine
  verinin okunup cache'lenmesi, skorlama süresine raf filtresi ve değerlendirme de dahil.

### E6 – Ölçekleme: laptop, tek bulut makinesi ve Dataproc
ALS rank 32. Süreler saniye cinsinden; ± olan satırlar tekrarlı koşuların ortalaması ve standart sapması.

| Kurulum | Örneklem | Eğitim | Skorlama |
|---|---|---|---|
| Laptop | %10 | 63 ± 9 | 525 ± 135 |
| 1 bulut makinesi | %10 | 444 ± 0 | 1752 ± 22 |
| Dataproc 2 worker | %10 | 243 ± 2 | 1170 ± 20 |
| Dataproc 4 worker | %10 | 159 ± 3 | 471 ± 29 |
| Dataproc 7 worker | %10 | 105 ± 1 | 308 ± 37 |
| Laptop | %25 | 134 | 1443 |
| Dataproc 7 worker | %25 | 159 | 748 |
| Laptop (14 GB bellek) | %100 | **bellek yetmedi** | – |
| Laptop (18 GB bellek, 20 block) | %100 | 612 | 8781 (2,4 saat) |
| Dataproc 7 worker | %100 | 466 ± 21 | 5084 (1,4 saat) |

- **Denenen cluster kurulumlarında iki adım da hızlandı.** Ama block sayısı cluster büyüdükçe değişti (8, 16, 28),
  yani bu saf bir worker sayısı etkisi değil. Final'de sabit block sayısıyla tekrar edilecek.
- Tek bir bulut makinesi (4 çekirdek) laptoptan yavaş. Güçlü tek bir makine iyi bir referans (McSherry 2015, "COST").
- %10'da skorlamada 4 ve 7 worker laptoptan hızlı. Eğitimde ise laptop %25'e kadar daha hızlı.
- Tüm veride cluster iki adımda da hızlı (skorlama 1,73×). Laptop ise varsayılan bellekle çöktü ve bellek
  ayarı gerektirdi. Skorlama hızlanması veri büyüdükçe düzenli artmıyor: %10'da 1,70×, %25'te 1,93×, %100'de 1,73×.
- %10 koşularında aynı block sayısı laptopta ve cluster'da aynı Recall/MAP'i verdi.

### E8 – Spark ayarları (shuffle, caching, block sayısı, makine tipi)
16 worker vCPU, %10 örneklem. Her seferinde varsayılandan sadece bir ayar değiştirildi ve her ayar 2 kez koştu.
Varsayılan: 4× `n2-standard-4`, 16 ALS block, 64 shuffle partition, veri bellekte cache'li.

| Ayar | Eğitim | Skorlama | En yoğun executor'ın en yüksek JVM heap'i |
|---|---|---|---|
| Varsayılan | 159 ± 3 | 471 ± 29 | 3,2 GB |
| Shuffle partition 32 | 183 ± 6 | 536 ± 7 | 2,9 GB |
| Shuffle partition 128 | 145 ± 2 | 513 ± 2 | 3,1 GB |
| Disk-only storage (input cache yok, ALS blokları sadece diskte) | 160 ± 14 | 526 ± 6 | 3,2 GB |
| ALS block 8 | 152 ± 0 | 588 ± 16 | **4,5 GB** |
| ALS block 32 | 159 ± 0 | 500 ± 5 | 2,5 GB |
| 2× `n2-standard-8` (aynı 16 vCPU) | 142 ± 0 | 566 ± 22 | 3,2 GB |

- **Shuffle:** 32 partition az geliyor, iki adım da yaklaşık %15 yavaşlıyor. 128 sadece eğitimi hızlandırıyor.
  Bu yüzden 64'te kalıyoruz.
- **Storage:** Disk-only storage'da skorlama yaklaşık %10 yavaş. Bu ayar hem input cache'i kaldırıyor hem ALS
  bloklarını diske yazıyor, yani tek bir cache anahtarının etkisi değil. Tek makinede tek koşuluk gözlem: yerel SSD
  ile eğitim 444 sn, `pd-standard` diskle 650 sn sürdü (boot diski de değişmişti, kontrollü bir deney değil).
- **Block sayısı:** 8 block'ta en yoğun executor 5 GiB'lık (≈5,37 GB) heap'inin 4,5 GB'ını kullanıyor ve
  skorlama en yavaş.
  32 block en az belleği kullanıyor.
- **Makine tipi:** Daha az sayıda büyük makine eğitimi hızlandırıyor (nedeni ölçülmedi; ağ trafiğinin azalması
  olası bir açıklama). Ama skorlamayı yavaşlatıyor.
- Executor heap'i iş başladığından beri ölçülen en yüksek değer. Skorlamaya özel ek bellek olarak okunmamalı. Gece
  yapılan ilk cluster koşularında executor belleği ölçülmedi.

### E9 – Hızlı top-K skorlama ve tek makinede tüm veri (Kaggle, Aralık)
Google Cloud'un yeni deneme hesabı açılamadı (kart reddedildi, sonra ön ödeme istendi). Bu yüzden ağır koşular
Kaggle'da yapıldı: tek makine, 4 vCPU, ~30 GB RAM. Ayrıntılar ve tüm tablolar:
[results/RESULTS_KAGGLE.md](results/RESULTS_KAGGLE.md).

Önceki deneylerde ALS süresinin ~%90'ı skorlamaya gidiyordu. Rank 16'dan 64'e çıkınca skorlama sadece ~%16
yavaşladı. Demek ki zaman hesaplamaya değil, Spark'ın `recommendForUserSubset` içindeki join, shuffle ve
sıralama işlerine gidiyor. `src/10_fast_scoring.py` iki yöntem ekliyor:
- **Broadcast skorlama (kesin):** Kitap vektörleri her worker'a bir kez gönderiliyor. Kullanıcılar numpy matris
  çarpımıyla skorlanıyor, en iyi 200 kitap `argpartition` ile seçiliyor. Shuffle yok. Sonuç Spark ile aynı.
- **Popüler aday skorlama:** Aynı yöntem, ama sadece kesimden önceki 62 günde en çok eklenen 20.000 kitap
  üzerinde. Bu, kataloğun %0,9'u. ALS zaten neredeyse sadece bu kitapları önerdiği için doğruluk değişmiyor.

**Tüm veri** (228M etkileşim, 291.641 test kullanıcısı, 2,34M kitap, rank 32, α = 10). "Toplam" süreye raf
filtresi ve değerlendirme dahil; E6'daki skorlama süreleri de böyle ölçülmüştü.

| Kurulum | Çekirdek | Eğitim | Toplam skorlama | Recall@10 | MAP@10 |
|---|---|---|---|---|---|
| Laptop, Spark skorlama | 10 | 612 | 8781 | 0,0086 | 0,0058 |
| Dataproc 7 worker, Spark skorlama | 28 | 466 | 5084 | 0,0085 | 0,0058 |
| **Kaggle, broadcast** (3 koşu ort.) | 4 | 2898 | **3735** | 0,0085 | 0,0058 |
| **Kaggle, popüler 20k** (3 koşu ort.) | 4 | 2898 | **433** | 0,0085 | 0,0058 |

- **4 çekirdekli tek makine, 28 çekirdekli cluster'dan hızlı skorluyor:** popüler 20k ile ortalama 12 kat
  (3 koşuda 9,7–18 kat), kesin broadcast ile ortalama 1,4 kat. Doğruluk aynı.
- **Kaggle oturumlarının hızı değişiyor:** Aynı iş bazı oturumlarda 1,9 kat yavaş koştu (nedeni bilinmiyor).
  Aynı oturumdaki oran ise sabit: popüler 20k, broadcast'ten 8–9 kat hızlı.
- **Uçtan uca** (eğitim + tüm kullanıcılara öneri): tek makinede ortalama ~56 dk (35–66), 7 worker'lı
  cluster'da ~93 dk.
- **Artık darboğaz eğitim.** Eğitim cluster'da iyi ölçekleniyor (7 worker'da 8 dk, Kaggle'da ortalama 48 dk).
- **%10 örneklemde** aday üretimi broadcast ile 7,3 kat, popüler 20k ile 82 kat hızlandı.
- **Kaggle'da tuning tablosu** (rank 16/32/64 × α 1/5/10/40, doğrulama dönemi): rank önemli, α pek değil. En iyi
  sonuç rank 64, α = 1: MAP 0,0080, Recall 0,0107. Popülerlik: MAP 0,0081, Recall 0,0122.
- **Davranış ağırlıkları fayda etmedi** (Colab, doğrulama dönemi, %10, rank 32, α = 10). Güven değeri
  `1 + w_okundu*okundu + w_puan*(puan >= 4) + w_yorum*yorumlandı`:

  | Ağırlıklar (okundu, puan, yorum) | Recall@10 | MAP@10 |
  |---|---|---|
  | **0, 0, 0 (düz ALS)** | **0,0101** | **0,0075** |
  | 1, 1, 1 | 0,0095 | 0,0070 |
  | 1, 3, 3 | 0,0094 | 0,0068 |
  | 0, 2, 4 | 0,0097 | 0,0072 |

  Üç ağırlıklandırmanın hepsi düz ALS'nin altında (MAP'te %4–9 düşüş). Bu, interim'deki laptop sonucuyla da
  uyumlu. Düz ALS hücresi Kaggle tablosundakiyle birebir aynı. Ham sayılar: `results/metrics_colab.jsonl`.
- **LSH** %10 örneklemde Colab'ın 2 çekirdeğinde saatlerce bitmedi ve durduruldu. Poetry'de kullanıcı başına kitapların
  ~%11'ini aday tutuyor; bu, popüler 20k adaydan çok daha fazla iş. Bu ölçekte LSH'ye gerek yok.

### E10 – Ölçek eğrisi, anlamlılık testi, karışım modeli, cold-start (Aralık)
Ayrıntılar: [results/RESULTS_KAGGLE.md](results/RESULTS_KAGGLE.md). Kaggle defterleri `beyond-ratings-curve`,
`-repeats`, `-analysis`; cold-start laptopta.

- **Veri boyutu eğrisi (%10 / 25 / 50 / 100, her boyut 3 koşu):** Popüler 20k skorlama veriyle doğrusal büyüyor
  (%10→%50: 4,1 kat). Kesin broadcast daha hızlı büyüyor (6,5 kat), çünkü hem kullanıcı hem kitap sayısı artıyor.
  Doğruluk her boyutta aynı. %50 örneklem tüm veriden türetildi (poetry'de sıfırdan kurulanla birebir aynı).
- **ALS mi popülerlik mi? (eşleştirilmiş test, 291.641 kullanıcı):** Popülerliğin Recall'u daha yüksek (ALS
  −%9,3, p = 8e−10), ALS'nin MAP'i daha yüksek (+%7,5, p = 1e−5). %10 örneklemde MAP farkı anlamlı değil.
- **Popüler liste neden yetiyor:** En popüler 20.000 kitap (kataloğun %0,85'sı) ALS'nin ilk 10 önerisinin
  %98,5'ini içeriyor. Ama test kitaplarının sadece %48'i bu listede: uzun kuyruğu iki yöntem de bulamıyor.
- **ALS + popülerlik karışımı (yeni en iyi model):** İki sıralamanın ağırlıklı reciprocal-rank birleşimi;
  ağırlık λ = 0,6 doğrulama döneminde seçildi. Tüm veride Recall 0,0113, MAP 0,0074: popülerlikten %21 / %37,
  ALS'den %33 / %28 iyi, hepsi p < 1e−60. Ek maliyet 94 sn.

  | Tüm veri | Recall@10 | MAP@10 |
  |---|---|---|
  | ALS | 0,0085 | 0,0058 |
  | Popülerlik | 0,0094 | 0,0054 |
  | **Karışım (λ = 0,6)** | **0,0113** | **0,0074** |

- **Cold-start (geçmişi olmayan 5.636 kullanıcı):** Popülerlik ile Recall 0,0215, MAP 0,0259. MAP, geçmişi
  olan kullanıcılardakinin ~5 katı: yeni kullanıcılar çoksatanları ekliyor.
- **Sıradaki:** graf yöntemi (E11'de), örnek öneriler, final raporu. Liste:
  [NEXT_STEPS.md](NEXT_STEPS.md).

### E11 – Graf yöntemi: RP3β rastgele yürüyüş (Gonca, Aralık)
Kod: `src/13_graph_rp3b.py`, `src/rp3b_core.py` (testler `tests/`). Ayrıntılar ve orijinal Kaggle çıktıları:
`EXPERIMENTS.md`, `results/graph/`, [results/RESULTS_KAGGLE.md](results/RESULTS_KAGGLE.md).

- **Yöntem:** Kullanıcı–kitap grafında üç adımlı rastgele yürüyüş; popüler kitaplar β ile cezalandırılıyor. Graf,
  hızlı skorlamadaki gibi sınırlı: en popüler 20.000 kitap ve her kullanıcının son 200 kitabı. Model eğitimi yok.
- **Seçim:** %10 örneklemde α ∈ {0,5; 1} × β ∈ {0; 0,3; 0,6} doğrulama döneminde (30.029 kullanıcı) denendi;
  MAP'e göre α = 0,5, β = 0,6 seçildi ve test setinde bir kez çalıştırıldı (28.725 kullanıcı).

  | %10 test | Recall@10 | MAP@10 |
  |---|---|---|
  | ALS | 0,0091 | 0,0058 |
  | Popülerlik | 0,0100 | 0,0061 |
  | ALS + popülerlik karışımı | 0,0116 | 0,0077 |
  | **Graf (RP3β)** | **0,0157** | **0,0108** |

- **Şimdiye kadarki en iyi model:** Popülerliğe göre Recall %56, MAP %78 daha yüksek (eşleştirilmiş bootstrap
  aralıkları sıfırın üstünde). Toplam süre 2 çekirdekte ~4 dakika.
- **Pilot sırasında açık kalanlar (sonra yapıldı, E12):** tüm veri, ALS ve karışımla eşleştirilmiş test, daha geniş α × β araması (daha büyük β işe yaramadı; 2. tur β 0,5 seçti).
- **Doğrulama (Gonca):** Aynı ALS modelinde Spark ve broadcast skorlama 100 kullanıcıda birebir aynı ilk 10
  listesini verdi.

### E12 – Graf yöntemi (RP3β) tüm veride: en iyi model (Aralık)
Gonca'nın %10 pilotu (E11) `src/graph.py` + `src/14_graph.py` ile tüm veriye ölçeklendi. Kaggle defteri
`beyond-ratings-graph`; ayrıntılar: [results/RESULTS_KAGGLE.md](results/RESULTS_KAGGLE.md), "Graph method".

- **Ne değişti:**
  - Benzerlik matrisi sürücüde (scipy) bir kez kuruluyor. Skorlama ve raf filtresi Spark worker'larında yapılıyor:
    pilot tüm rafları sürücüye topluyordu, bu 291 bin kullanıcıda belleğe sığmaz.
  - İki yeni seçenek var. Yürüyüş kullanıcının herhangi bir son kitabından başlayabiliyor. Son kitaplar daha ağır
    sayılıyor (yarı ömür 30 kitap).
- **Ayar (doğrulama dönemi, %10):** α 0,5, β 0,6 (pilotla aynı), 200 komşu. Kullanıcının **sadece son 50 kitabı**
  kullanılıyor ve yürüyüş her kitaptan başlıyor. Doğrulama MAP'i pilot ayara göre **%40 daha yüksek**. En büyük
  kazanç son kitaplardan geliyor: son haftalarda okunanlar, tüm raftan çok daha iyi tahmin ediyor.
- **Tüm veride sonuç (291.641 kullanıcı, eşleştirilmiş testler, hepsi p ≈ 0):**

  | Tüm veri | Recall@10 | MAP@10 | Farklı kitap |
  |---|---|---|---|
  | Popülerlik | 0,0094 | 0,0054 | 71 |
  | ALS | 0,0085 | 0,0058 | 9.040 |
  | Karışım ALS + popülerlik | 0,0113 | 0,0074 | |
  | **Graf (RP3β)** | **0,0298** | **0,0198** | **19.220** |

  Recall popülerliğe göre +%218, ALS'ye göre +%250, karışıma göre +%163. Graf + ALS birleşiminde doğrulama
  "sadece graf"ı seçti: ALS bir şey eklemiyor.
- **Hız:** Tüm akış 623 sn: son 50 kitap ve raflar 308 sn, graf kurulumu 126 sn, skorlama 171 sn. ALS'de yalnızca
  eğitim 1.972–2.942 sn sürüyor. Graf 3,5–5 kat daha hızlı ve 3 kat daha isabetli. En yüksek bellek 14 GB.
- **Neden bu kadar iyi:** Örnek kullanıcılarda graf çoğunlukla **okunan serinin sonraki kitaplarını** öneriyor
  (Y: The Last Man 2–5, Persepolis 2).
- **Seri kontrolü (`beyond-ratings-series`, tüm veri):** Veri setinin seri id'leri ciltleri birbirine bağlamıyor,
  bu yüzden seriler (seri adı, ilk yazar) ile yeniden kuruldu: 82.922 seri. Test kitaplarının %11'i,
  kullanıcının başladığı bir serinin devamı.
  - Model kullanmayan basit bir "serinin okunmamış kitapları" kuralı popülerliği, ALS'yi ve karışımı geçiyor
    (Recall 0,0197, MAP 0,0165).
  - Grafın isabetlerinin %37'si seri devamı. Ama seri kitapları tamamen çıkarılınca bile graf popülerliğin
    +%123 / +%146 üstünde ve isabetlerinin %78'ini koruyor. Kazanç sadece seriden gelmiyor.
  - Graf + seri kuralı (λ 0,3): Recall 0,0313, MAP 0,0220 (+%2,5 / +%4,6, p < 1e−14).
- **İkinci ayar turu (`beyond-ratings-graph2`, 16 Aralık):** α 0,35, β 0,5, yarı ömür 15 kitap, 400 komşu,
  30 bin hedef kitap. Doğrulama MAP'i 0,0173 → 0,0210 (+%21). %10 testinde MAP +%23. Tüm veride ise kazanç küçük:
  Recall 0,0306 (+%2,6), MAP 0,0210 (+%6,2). Bu tur 1.094 sn sürdü (matris daha büyük). Yine de ALS'den 2–3 kat
  hızlı. Örneklemde ayarlanan değerler tüm veriye ancak kısmen taşınıyor; ayar burada bitiyor.

---

## 4. Proposal'da olmayan ama yolda eklediklerimiz
- Interim planında genre alt kümesi vardı. Onun yerine doğrudan **%10, %25 ve %100 örneklemlerde** çalıştık.
- **Tek bulut makinesi** referansı eklendi. Laptop ile cluster arasındaki farkın ne kadarının makine sayısından
  geldiğini gösteriyor.
- **Laptopun tüm veri sınırı** ölçüldü: Varsayılan bellekle çöküyor.
- **Spark ayar karşılaştırması** (E8) ve **executor bellek ölçümü** eklendi.
- **Tuning rank'ı da kapsıyor.** Denenen 8 ayar içinde doğrulama MAP@10'u en yüksek olan rank 128 oldu.
- **Veriyi cluster kendisi indiriyor.** Laptoptan yüklemek saatler sürecekti.
- **EDA'ya mevsimsellik analizi** eklendi: Ocak zirvesi.

---

## 5. Görev dağılımı
| | Interim (liderlik ettiği işler) |
|---|---|
| **Büşra** | Train/test split, değerlendirme kodu, ALS modelleri ve tuning (E4, E5, E7) |
| **Sude** | Spark ve Google Cloud kurulumu, ilk cluster deneyleri, Parquet dönüşümü, cluster ölçekleme koşuları (E1, E6) |
| **Gonca** | Keşifsel analiz ve grafikler, okuma benchmark'ı, Spark ayar karşılaştırması (E2, E3, E8) |

Raporu hep birlikte yazdık. Herkesin kendi kısmını anlatabilmesi için ilgili script'lere bir göz atmasında
fayda var (bkz. bölüm 7). Final işleri için önceden görev dağılımı yok (bkz. bölüm 6).

---

## 6. Bundan sonra ne yapılacak?
> **Güncelleme (14 Aralık):** Aşağıdaki plan interim teslimi öncesinde yazıldı. O zamandan beri:
> - **Hızlı skorlama yapıldı:** Skorlama darboğazı LSH'ye gerek kalmadan çözüldü (E9).
> - **Yeni Google Cloud projesi açılamadı:** Ölçekleme için eldeki Dataproc ölçümleri kullanılıyor.
> - **Tuning tablosu Kaggle'da, ağırlık denemesi Colab'da koştu.** Ağırlıklar fayda etmedi (E9).
> - **Ölçek eğrisi, anlamlılık testi, ALS + popülerlik karışımı ve cold-start yapıldı (E10).**
> - **Graf yöntemi RP3β %10'da en iyi model (E11, Gonca).**
> - **Graf yöntemi (RP3β) tüm veride koştu ve en iyi model oldu (E12):** popülerliğin ~3 katı Recall, ALS'den hızlı.
> - **Çekirdek ölçeklemesi (16 Aralık):** %10 işi 1 → 2 çekirdekte 1,4–1,9× hızlandı, 2 → 4'te hızlanmadı
>   (Kaggle'ın 4 vCPU'su büyük olasılıkla 2 fiziksel çekirdek). Hız kazancı yöntemden geliyor, çekirdekten değil.
> - **Rank 64, α 1 ALS** de popülerlikten anlamlı farklı değil; karışımı rank 32 karışımıyla hemen hemen aynı, 2× eğitim süresiyle.
>   Raporda rank 32, α 10 kalıyor.
>
> Final raporu için yeni tablolar hazır: `report/generated/tab_fast_scoring.tex` ve
> `report/generated/tab_tune_grid.tex`.

**Teslime kadar (1 Aralık)**
1. Herkes raporu okuyup düzeltmelerini iletir; Team Contributions'ta adının geçtiği işlerin kodlarına göz atar
   (bkz. bölüm 7).
2. Zip (`report/YZV411E_progress_report.zip`) **1 Aralık 23:59'dan önce** Ninova'ya yüklenir.

**Final'e kadar kalan işler**
Görevleri önceden dağıtmadık; kim uygunsa o işi alır. İşler büyük ölçüde birbirinden bağımsız, aynı anda
yürüyebilir. Önerilen sıra: LSH ve ölçekleme çalışması paralel başlar, model işleri arada yapılır, ikincil işler
ve final raporu en sona kalır.

| İş | Ne yapılacak | Nerede / süre |
|---|---|---|
| **1. LSH aşaması** (en büyük ve en riskli iş) | %10'da kesin skorlamayla aynı model, kullanıcılar ve raf filtresi kullanılır. ALS vektörlerine Euclidean dönüşüm uygulanır, Spark LSH ile en yakın kitaplar bulunur. Kova genişliği ve hash tablosu sayısı denenir. Dönüşüm, index ve arama süreleri ayrı ölçülür. Top-10 örtüşmesi, Recall@10 ve MAP@10 karşılaştırılır. En iyi ayar %25 ve tüm veride tekrarlanır. | %10 laptopta, büyük veri cluster'da; 1–1,5 hafta |
| **2. Ölçekleme çalışması** | Yeni bir Google Cloud projesi açılır (şimdiki kredi 30 Kasım'da bitiyor) ve `dataproc.sh`'taki proje ve bucket adları güncellenir. Block sayısı sabit tutularak tek VM, 2, 4 ve 7 worker koşulur. %10 / %25 / %50 / tüm veri, her ayar 5 kez. Speed-up grafikleri çizilir, en iyi ayarlar tüm veride denenir. | Cluster; yaklaşık 1 hafta, çoğu bekleme |
| **3. Model kalitesi** | Ağırlıklar doğrulama döneminde ayarlanır; ALS ile popülerlik karıştırılır; ayarlı ALS (rank 128) cluster'da eğitilir. | Laptop; 3–5 gün |
| **4. Cold-start** | 538 cold-start kullanıcıya popülerlik önerilir, sonuç ayrı raporlanır. | Laptop; yarım gün |
| **5. İkincil işler** | Kitap metadatası ve türlerle örnek öneriler; yıl bölümlemesinin (partition pruning) execution plan'da kontrolü. | Laptop; 1–2 gün |
| **6. Final raporu** | Yeni tablolar ve grafikler `make_assets.py` ile üretilir. | Hep birlikte; 2–3 gün |

Toplam yaklaşık 2–3 haftalık iş var. En riskli parça LSH (doğruluk ne kadar düşecek?), bu yüzden ona erken
başlamakta fayda var. Kodu kendi bilgisayarında çalıştırmak için: [KURULUM.md](KURULUM.md).

---

## 7. Dosyalar nerede?
Hepsi `Odevler/Project/` altında:

| Dosya | İçerik |
|---|---|
| `src/00_fetch_raw.py` | Veriyi UCSD'den Cloud Storage'a indirme |
| `src/01_convert_to_parquet.py` | gzip → Parquet (E1) |
| `src/02_benchmark_read.py` | Okuma benchmark'ı (E2) |
| `src/03_eda.py`, `src/03b_eda_report.py`, `src/eda_figures.py` | EDA ve grafikler (E3) |
| `src/evaluation.py`, `src/04_split_and_popularity.py` | Split, metrikler, popülerlik (E4) |
| `src/05_als.py` | ALS eğitimi ve skorlama (E5, E6, E8). Seçenekler: `--blocks`, `--shuffle-partitions`, `--storage` |
| `src/06_tune_als.py` | Doğrulama dönemiyle tuning (E7) |
| `src/dataproc.sh` | Cluster açma, iş gönderme, kapatma (`MACHINE=` ile makine tipi seçilir) |
| `src/e6f_settings.sh` | E8 ayar karşılaştırması kampanyası |
| `src/07_shortlist_check.py` | 200'lük kısa listede 10'dan az öneri alan kullanıcıları sayar |
| `results/metrics.jsonl` | Tüm ölçümler (süre, RAM, executor belleği, metrikler) |
| `src/10_fast_scoring.py` | Spark, broadcast ve popüler aday skorlamanın karşılaştırması (E9) |
| `src/09_lsh.py` | LSH ile yaklaşık top-K (şimdilik sadece poetry'de denendi) |
| `kaggle/run_kaggle.py`, `kaggle/kernel-metadata.json` | Kaggle'da koşturma (Spark internetsiz kuruluyor) |
| `colab/beyond_ratings_colab.ipynb` | Colab not defteri (sonuçlar Google Drive'a yazılıyor) |
| `results/metrics_kaggle.jsonl`, `results/RESULTS_KAGGLE.md` | Kaggle ölçümleri ve okunur özeti (E9) |
| `results/metrics_colab.jsonl` | Colab'daki ağırlık denemesi ve LSH koşusu (E9) |
| `src/11_analysis.py`, `src/12_cold_start.py`, `src/topk.py` | Anlamlılık, kapsama, karışım; cold-start; ortak broadcast top-K (E10) |
| `kaggle/push.sh`, `NEXT_STEPS.md` | Kaggle defterlerini başlatma; final öncesi yapılacaklar listesi |
| `report/progress_report.tex` | Rapor. Tablolar ve şekil `report/make_assets.py` ile ölçümlerden üretiliyor |
| `KURULUM.md`, `environment.yml` | Kendi bilgisayarında kurulum ve küçük veriyle deneme |
| `team_brief/team_brief.pdf` | Ekip için Türkçe özet: sözlük, bileşenler, sonuçlar, "hoca sorarsa" cevapları |

**Komutlar** (proje klasöründen):
- Ortamı açmak için:
  ```bash
  conda activate bda
  ```
- Örnek bir deneyi çalıştırmak için:
  ```bash
  python src/05_als.py --pct 10
  ```
- Raporu yeniden üretmek için (sayfa sınırını da kontrol eder):
  ```bash
  bash report/make_submission.sh
  ```

## Kaynaklar
- M. Wan, J. McAuley, "Item Recommendation on Monotonic Behavior Chains," RecSys 2018 (veri seti)
- M. Wan, R. Misra, N. Nakashole, J. McAuley, "Fine-Grained Spoiler Detection from Large-Scale Review Corpora," ACL 2019 (veri seti)
- Y. Hu, Y. Koren, C. Volinsky, "Collaborative Filtering for Implicit Feedback Datasets," ICDM 2008 (implicit ALS)
- Y. Bachrach et al., "Speeding Up the Xbox Recommender System Using a Euclidean Transformation for Inner-Product Spaces," RecSys 2014 (LSH öncesi dönüşüm)
- F. McSherry, M. Isard, D. G. Murray, "Scalability! But at what COST?," HotOS 2015 (tek makine ile cluster karşılaştırması)
