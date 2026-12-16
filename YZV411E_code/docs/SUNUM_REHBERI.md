# Beyond Ratings: Sunum Hazırlık Rehberi

*YZV411E Big Data Analytics · Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan · Aralık 2026*

Bu belge, sunumdan önce üçümüzün de projenin **her ayrıntısını** aynı şekilde bilmesi için yazıldı. Önerdiğimiz
şeyi, adım adım yaptığımız işi, sayıları, karşılaştığımız sorunları ve olası soruların cevaplarını içeriyor.
İngilizce sürümü: [PRESENTATION_GUIDE.md](PRESENTATION_GUIDE.md).

- Tüm sayılar ölçüm dosyalarından geliyor: `results/metrics*.jsonl`. Okunur tabloların hepsi
  [results/RESULTS_KAGGLE.md](../results/RESULTS_KAGGLE.md) içinde.
- Grafikler sunumda doğrudan kullanılabilsin diye İngilizce. Kodları: `report/presentation_figures.py` ve
  `report/explain_figures.py`.
- Sunum: 12 dakika anlatım, 5 dakika soru. Notun %70'i sunumdan geliyor. Değerlendirme ölçütleri: içerik, anlatım,
  süre, soru-cevap, teknik derinlik ve sayısal sonuçlar.

---

## 0. Tek paragrafta proje

Goodreads kullanıcılarının **bir sonraki rafa ekleyeceği kitabı** tahmin ediyoruz. Veri 228,6 milyon rafa
ekleme, 876 bin kullanıcı ve 2,36 milyon kitap. Proposal'da Spark ile dağıtık bir implicit ALS ve okuma, puan, yorum
sinyalleriyle ağırlıklandırılmış bir ALS önermiştik. Yolda üç şey öğrendik:

1. **Asıl darboğaz eğitim değil, skorlama.** Spark'ın hazır öneri fonksiyonu sürenin ~%90'ını alıyordu. Kendi
   skorlama yöntemlerimizle tüm kullanıcılara öneri süresi, 28 çekirdekli cluster'daki 5.084 saniyeden tek bir
   4 çekirdekli makinede **234 saniyeye** indi. Sonuç birebir aynı (kesin).
2. **Davranış ağırlıkları (okundu, puan, yorum) ALS'yi iyileştirmedi.** ALS de popülerliği zor geçti.
3. **Kullanıcı–kitap grafında rastgele yürüyüş (RP3β) en iyi model oldu.** Popülerliğin 3,3 katı Recall, ALS'nin
   3,6 katı MAP. Üstelik ALS'den ~3 kat hızlı ve model eğitimi gerektirmiyor.

| | Popülerlik | ALS | **Graf (RP3β)** |
|---|---|---|---|
| Recall@10, tüm veri | 0,0094 | 0,0085 | **0,0306** |
| MAP@10, tüm veri | 0,0054 | 0,0058 | **0,0210** |
| Uçtan uca süre, 4 vCPU | – | ~3.176 sn | **1.094 sn** |

![Pipeline](figures/fig_pipeline.png)

---

## 1. Problem

**Görev:** Bir kullanıcının 1 Eylül 2017'ye kadarki raf geçmişine bakarak, sonraki iki ayda rafına ekleyeceği
kitapları tahmin etmek. Her kullanıcıya 10 öneri veriyoruz. Ölçtüğümüz şey, bu 10 öneriden kaçının gerçekten
eklendiği.

**Neden zor?**
- **Katalog çok büyük:** 2,34 milyon kitaptan 10 tanesini seçiyoruz. Rastgele tahminle isabet neredeyse imkânsız.
- **Veri çok dengesiz (long tail):** kitapların en popüler %1'i etkileşimlerin %53'ünü alıyor. Bu yüzden
  "herkese çoksatanları öner" (popülerlik) çok güçlü bir rakip.
- **Açık puan yok gibi:** etkileşimlerin %54'ü puansız. Sadece "rafa ekledi" bilgisi var (implicit feedback).
  Bir kitabı eklememek, beğenmemek anlamına gelmiyor.

**Neden büyük veri?**
- Ana dosya 11,5 GB sıkıştırılmış JSON. gzip bölünemediği için Spark onu **tek bir task** ile okuyor.
- 228 milyon satırda eğitim ve join işlemleri tek makinede bellek ve zaman sınırına dayanıyor. Laptop, tüm
  veride varsayılan bellekle çöktü.
- **Skorlama** en ağır kısım: 291.641 test kullanıcısı × 2,34 milyon kitap = **6,8 × 10¹¹ skor**. Her skor 32
  boyutlu bir iç çarpım.

---

## 2. Veri seti

**Kaynak:** UCSD Goodreads veri seti (Wan & McAuley, RecSys 2018; Wan vd., ACL 2019). 2017'de herkese açık
raflardan toplandı.

**Kullandığımız dosyalar:**

| Dosya | Boyut | Ne için |
|---|---|---|
| `goodreads_interactions_dedup.json.gz` | 11,5 GB (gzip) | Ana veri. Tarih bilgisi olan tek etkileşim dosyası. |
| `book_id_map.csv`, `user_id_map.csv` | 38 + 35 MB | Metin ID'leri, Spark ALS'nin istediği tam sayı ID'lere çevirmek için |
| `goodreads_books.json.gz` | 2,1 GB (gzip) | Kitap adı, yazar, seri. Sadece örnek öneriler ve seri haritası için. Model girdisi değil. |
| `goodreads_book_authors.json.gz`, `goodreads_book_genres_initial.json.gz` | 18 + 24 MB | Örneklerde yazar adı ve tür |

**Bir etkileşim satırındaki alanlar** (Parquet'e çevirdiğimiz şema):

| Alan | Anlamı | Nasıl kullandık |
|---|---|---|
| `user_id`, `book_id` | Kim, hangi kitap | ALS ve graf için tam sayı ID |
| `date_added` | Rafa ekleme zamanı | Zaman ayrımı (train/test), son kitaplar, popülerlik penceresi |
| `is_read` | Okundu mu | Ağırlıklı ALS'de sinyal |
| `rating` | 0–5 yıldız (0 = puansız) | Ağırlıklı ALS'de sinyal (puan ≥ 4) |
| `is_reviewed` | Yorum yazılmış mı (review metninden türetildi, metin atıldı) | Ağırlıklı ALS'de sinyal |
| `date_updated`, `read_at` | Son güncelleme, okuma tarihi | Sızıntıyı önlemek için: sinyal sadece `date_updated` kesimden önceyse sayıldı |

**Temel sayılar** ([EDA.md](../results/eda_interactions/EDA.md)):

| | |
|---|---|
| Etkileşim (rafa ekleme) | 228.648.342 |
| Kullanıcı / kitap | 876.145 / 2.360.650 |
| Okunmuş / puanlanmış / yorumlanmış | %49,0 / %45,7 / %7,1 |
| Ortalama puan (puanlı olanlarda) | 3,94 |
| Son ekleme | 5 Kasım 2017 |
| Test döneminde (1 Eylül sonrası) ekleme | 4.990.737 |
| Medyan etkileşim: kullanıcı / kitap | 100 / 9 |
| En aktif %1'in etkileşim payı: kullanıcı / kitap | %18,2 / **%52,7** |

**EDA'dan sunumda kullanılacak dört bulgu:**

![Aylık eklemeler](../results/eda_interactions/fig1_adds_per_month.png)

- 2012'den sonra ayda ~3 milyon ekleme var. **Okunma oranı %90'dan %31'e düşüyor.** Son eklemelerin çoğu
  "to-read" rafında, yani henüz okunmamış. Bu, `is_read` sinyalinin yeni eklemelerde zayıf olacağını önceden
  gösteriyordu (ve gerçekten de ağırlıklar işe yaramadı, bkz. 5.4).

![Long tail](../results/eda_interactions/fig2_long_tail.png)

- **Long tail:** kitapların en popüler %1'i etkileşimlerin %52,7'sini alıyor. Bu hem popülerliği güçlü yapıyor
  hem de ALS'de bazı blokların çok büyümesine (veri çarpıklığı, skew) yol açıyor.
- **Puansız %54:** açık puan modeli (explicit ALS) yerine implicit ALS seçmemizin nedeni.
- **Mevsimsellik:** 2013'ten beri her yılın en yoğun ayı Ocak (yeni yıl okuma hedefleri). Test dönemimiz
  (Eylül–Ekim) bir Ocak zirvesi içermiyor, yani "normal" aylar.

---

## 3. Ne önermiştik, ne yaptık?

**Proposal'daki plan:**
1. gzip JSON'u bir kez okuyup yıl bazında bölünmüş Parquet'e çevirmek, okuma süresini ölçmek.
2. Tarihe göre zaman ayrımı (kesim 1 Eylül 2017), Recall@10 ve MAP@10.
3. İki baseline: popülerlik ve düz implicit ALS.
4. **Katkımız:** okuma, puan ve yorum sinyalleriyle ağırlıklandırılmış ALS (güven ağırlıkları doğrulama döneminde
   seçilecekti).
5. Ölçekleme: aynı kod laptopta ve farklı worker sayılı Dataproc cluster'larında; runtime ve speed-up grafikleri.
6. Interim'den sonra: skorlamayı LSH ile hızlandırmak.

**Gerçekte ne oldu:**

| Plan | Durum | Ne değişti, neden |
|---|---|---|
| Parquet dönüşümü + okuma ölçümü | ✅ Yapıldı | Group-by sorgusunda ~150× hızlanma |
| Zaman ayrımı, Recall/MAP, popülerlik | ✅ Yapıldı | Aynen plandaki gibi. Ayrıca doğrulama dönemi (Tem–Ağu) ve eşleştirilmiş anlamlılık testleri eklendi. |
| Genre alt kümesi ile prototip | 🔄 Değişti | Yerine iç içe kullanıcı örneklemleri (%10 ⊂ %25 ⊂ %50 ⊂ %100) kullanıldı. Her boyutta aynı kullanıcılar var, karşılaştırma adil. |
| Ağırlıklı ALS (ana katkı) | ✅ Denendi, **işe yaramadı** | Üç ağırlık setinin hepsi düz ALS'den %4–9 kötü (bkz. 5.4). Negatif sonuç da bir bulgu. |
| Dataproc ölçeklemesi | ✅ Kısmen | Laptop, tek VM, 2/4/7 worker ölçüldü. Kredi bittikten sonra yeni Google Cloud hesabı ön ödeme istedi. Ağır koşular ücretsiz Kaggle'a (4 vCPU, 30 GB) taşındı. |
| LSH ile hızlı skorlama | ❌ Gerek kalmadı | Daha basit ve **kesin** iki yöntem bulduk (popüler adaylar, sınırlı skorlama). LSH %10'da saatlerce bitmedi. |
| (Planda yoktu) Graf yöntemi RP3β | ✅ En iyi model | Veri bir kullanıcı–kitap grafı, bu yüzden graf yöntemi denendi. Gonca %10'da pilotu yaptı, sonra tüm veriye ölçeklendi. |
| (Planda yoktu) ALS + popülerlik karışımı, seri kontrolü, cold-start | ✅ | Zayıf noktaları anlamak ve sonuçları sınamak için |

**Sunumda bunu nasıl anlatmalı:** "Proposal'daki soruyu cevapladık (ağırlıklar yardımcı olmuyor). Ölçerken asıl
darboğazın skorlama olduğunu bulduk ve çözdük. Sonra verinin graf yapısını kullanan bir yöntemle doğruluğu 3 katına
çıkardık."

---

## 4. Değerlendirme düzeni

![Zaman ayrımı](figures/fig_split.png)

**Zaman ayrımı.** 1 Eylül 2017 öncesi eğitim, sonrası (5 Kasım'a kadar) test. Rastgele değil zamana göre ayırdık,
çünkü gerçek hayatta geçmişten geleceği tahmin ediyoruz. Rastgele ayrım geleceği sızdırırdı.

**Test hedefleri.** Bir kullanıcı için test hedefleri: kesimden sonra eklenen, kullanıcının rafında daha önce
olmayan ve eğitimde görülmüş kitaplar. Rafta zaten olan kitaplar önerilmiyor (**raf filtresi**).

**Kullanıcılar.**
- Tüm veri: **291.641 test kullanıcısı** (hem geçmişi hem en az bir test hedefi olanlar).
- %10 örneklem: 28.725 kullanıcı. Örneklem kullanıcı ID'sinin hash'iyle seçiliyor (`xxhash64(user_id) mod 100 < p`),
  bu yüzden iç içe: %10'daki her kullanıcı %25'te de var.
- **Cold-start:** geçmişi olmayan 5.636 kullanıcı ayrı değerlendirildi (bkz. 5.14).

**Doğrulama dönemi.** Ayar seçimi asla test setinde yapılmadı. Doğrulama için 1 Temmuz öncesi eğitim,
Temmuz–Ağustos hedef olarak kullanıldı (%10'da 30.029 kullanıcı). En iyi ayar dondurulup test setinde **bir kez**
çalıştırıldı.

**Metrikler** (`src/evaluation.py`). Kullanıcı u'nun test kitapları T_u, önerileri sıralı 10 kitap:
- **Recall@10** = (ilk 10'daki isabet sayısı) / |T_u|. "Kullanıcının eklediklerinin ne kadarını bulduk?"
- **AP@10** = Σ (isabet olan her r sırası için precision@r) / min(|T_u|, 10). **MAP@10** bunun ortalaması.
  "İsabetleri listenin ne kadar üstüne koyduk?" Sırayı da ödüllendiriyor.
- Ortalama tüm değerlendirme kullanıcıları üzerinden. İsabeti olmayan kullanıcı 0 sayılıyor.

**Sayılar neden küçük (0,01–0,03)?** 2,34 milyon kitaplık katalogdan 10 kitap seçiyoruz. Kullanıcılar iki ayda
ortalama ~15 kitap ekliyor (%10 örneklemde 436 bin hedef, 28.725 kullanıcı), yani 10 öneriyle bunların en fazla
10'u bulunabilir. Önemli olan göreli fark: graf, popülerliğin 3,3 katı kitabı buluyor.

**Anlamlılık testleri** (`src/11_analysis.py`, `src/analysis_statistics.py`). İki yöntem aynı kullanıcılarda
çalıştığı için **eşleştirilmiş (paired)** test yapıyoruz: her kullanıcı için iki yöntemin Recall ve AP farkı.
- %95 bootstrap aralığı: kullanıcılar 1.000 kez yeniden örneklenip ortalama fark hesaplanıyor.
- Eşleştirilmiş t-testi: p-değeri.
- 291 bin kullanıcıyla küçük farklar bile anlamlı çıkabiliyor. Bu yüzden hem p'yi hem yüzde farkı söylüyoruz.

---

## 5. Adım adım yaptıklarımız

### 5.1 Parquet dönüşümü ve okuma hızı (E1, E2)

**Sorun:** gzip dosyası bölünemez. Spark onu tek bir task ile, tek çekirdekte okuyor. Her deneyde bunu
tekrarlamak saatler demek.

**Çözüm** (`src/01_convert_to_parquet.py`): dosya bir kez okunup Parquet'e çevrildi.
- Şema elle verildi (Spark'ın şemayı tahmin etmek için dosyayı iki kez okumasını önler).
- Review metinleri atıldı, sadece "yorum var mı" (`is_reviewed`) tutuldu.
- Tarih metinleri timestamp'e, metin ID'ler tam sayıya çevrildi (ALS tam sayı ID istiyor).
- Veri `date_added` yılına göre bölündü (partition): zaman filtreleri sadece gereken yılları okuyor.

| | gzip JSON | Parquet |
|---|---|---|
| Boyut | 11,49 GB | **5,68 GB** (satır kaybı yok) |
| Input partition | 1 | 85 |
| İki sütunlu group-by | 260 sn | **1,72 sn** (5 koşu ort.) |
| Dönüşüm süresi | 16,3 dk (bir kez, laptop) | |

**Neden bu kadar hızlı?** Parquet sütun bazlı (sadece gereken iki sütunu okur), sıkıştırılmış ve bölünebilir
(85 task paralel okur). JSON her satırı metin olarak ayrıştırmak zorunda. Not: ~150× sadece bu sorgu için geçerli.
Parquet'te satır sayma metadata'dan geliyor, gerçek bir tarama değil.

### 5.2 Keşifsel analiz (E3)

Bölüm 2'deki bulgular. Spark SQL ile aylık hacim, okunma ve puan oranları, long tail ve mevsimsellik hesaplandı
(`src/03_eda.py`, `src/eda_figures.py`).

### 5.3 Zaman ayrımı ve popülerlik (E4)

`src/04_split_and_popularity.py`, `src/evaluation.py`.
- **Popülerlik baseline'ı:** kesimden önceki 62 günde en çok eklenen kitaplar, her kullanıcıya rafında olmayanlar.
- Bu basit yöntem güçlü çıktı. Projede herkesin geçmesi gereken çıta oldu.

### 5.4 Implicit ALS ve ağırlıklı ALS: proposal'ın ana fikri (E5)

**Implicit ALS** (Hu, Koren, Volinsky 2008; Spark MLlib). Her kullanıcı x_u ve her kitap y_i için 32 boyutlu bir
vektör öğreniliyor. Tahmin skoru iç çarpım x_uᵀy_i.
- Tercih p_ui = 1 (rafa eklemiş) ya da 0. Güven c_ui = 1 + α · r_ui.
- Amaç: Σ c_ui (p_ui − x_uᵀy_i)² + λ(‖x_u‖² + ‖y_i‖²). Eklenmemiş her kitap da "zayıf bir 0" olarak sayılıyor.
- "Alternating": kitap vektörleri sabitken her kullanıcı için kapalı formda en küçük kareler çözülüyor, sonra tersi.
  Bu yüzden Spark'ta paralelleşiyor: kullanıcılar ve kitaplar bloklara bölünüyor.
- Ayarlar: rank 32, α = 10, λ = 0,1, 10 iterasyon, seed 42, checkpoint her 5 iterasyonda.

**Ağırlıklı ALS (bizim önerimiz):** güven = 1 + w_okundu · okundu + w_puan · (puan ≥ 4) + w_yorum · yorumlandı.
Sızıntıyı önlemek için bir sinyal sadece `date_updated` kesimden önceyse sayıldı.

Sonuç (doğrulama dönemi, %10, Colab):

| Ağırlıklar (okundu, puan, yorum) | Recall@10 | MAP@10 | MAP değişimi |
|---|---|---|---|
| **0, 0, 0 (düz ALS)** | **0,01006** | **0,00748** | – |
| 1, 1, 1 | 0,00955 | 0,00704 | −%5,9 |
| 1, 3, 3 | 0,00937 | 0,00684 | −%8,6 |
| 0, 2, 4 | 0,00975 | 0,00716 | −%4,3 |

**Yorum:** Tahmin ettiğimiz şey bir sonraki *rafa ekleme* ve bunların çoğu yeni "to-read" kitaplar. Okumak, puan
vermek ve yorum yazmak farklı bir davranış. Onlara ağırlık vermek modeli değerlendirildiği hedeften uzaklaştırıyor
olabilir (bu yorum test edilmedi). Ağırlık verilmeyen tek set (`is_read`'e 0) en az zarar verdi. Laptopta yapılan ilk
deneme de aynı sonucu vermişti.

### 5.5 ALS ayarı (E7)

Doğrulama döneminde rank 16/32/64 × α 1/5/10/40 (Kaggle):

| Rank | α = 1 | α = 5 | α = 10 | α = 40 | Eğitim |
|---|---|---|---|---|---|
| 16 | 0,0070 | 0,0071 | 0,0070 | 0,0067 | 326 sn |
| 32 | 0,0077 | 0,0074 | 0,0075 | 0,0071 | 584 sn |
| 64 | **0,0080** | 0,0080 | 0,0079 | 0,0075 | 1.191 sn |

(MAP@10. Popülerlik: 0,0081.) **Rank önemli, α pek değil.** En iyi ALS bile doğrulamada popülerliği sadece
yakalıyor. Rank 64 testte de popülerlikten anlamlı farklı değil (MAP p = 0,74) ve eğitimi iki kat uzun. Bu yüzden
raporda rank 32, α 10 kaldı.

### 5.6 Ölçekleme: laptop, tek bulut makinesi ve Dataproc (E6, E8)

ALS rank 32, saniye (± tekrarların standart sapması):

| Kurulum | Örneklem | Eğitim | Skorlama (Spark'ın kendi fonksiyonu) |
|---|---|---|---|
| Laptop (Apple M4, 10 çekirdek) | %10 | 63 ± 9 | 525 ± 135 |
| 1 bulut makinesi (4 vCPU) | %10 | 444 | 1.752 |
| Dataproc 2 / 4 / 7 worker | %10 | 243 / 159 / 105 | 1.170 / 471 / 308 |
| Laptop, 14 GB bellek | %100 | **bellek yetmedi** | – |
| Laptop, 18 GB, 20 block | %100 | 612 | 8.781 (2,4 saat) |
| Dataproc 7 worker (28 çekirdek) | %100 | 466 ± 21 | 5.084 (1,4 saat) |

- Cluster iki adımı da hızlandırıyor. Ama ALS block sayısı cluster ile değişti (8/16/28), yani bu saf bir worker
  etkisi değil.
- Güçlü tek bir makine (laptop) iyi bir referans: %25'e kadar eğitimde cluster'dan hızlı. Bu, McSherry'nin
  "COST" makalesindeki uyarı: önce iyi bir tek makineyle karşılaştır.
- **Spark ayarları (4 worker, her seferinde bir ayar):** 32 shuffle partition az (~%15 yavaş). 128 sadece eğitimi
  hızlandırıyor. Disk-only storage skorlamayı ~%10 yavaşlatıyor. 8 block'ta en yoğun executor 5 GiB heap'in 4,5 GB'ını
  kullanıyor; 32 block en az bellek. Az sayıda büyük makine eğitimi hızlandırıyor ama skorlamayı yavaşlatıyor.
- **En önemli gözlem:** her kurulumda süre çoğunlukla skorlamaya gidiyor (laptopta tüm veride 612 sn eğitim, 8.781 sn
  skorlama). Bu bizi 5.7'ye götürdü.

### 5.7 Asıl darboğaz: skorlama ve üç hızlı yöntem (E9)

**Teşhis.** Spark'ın `recommendForUserSubset`'i toplam sürenin %65–90'ını alıyordu. Rank 16'dan 64'e çıkınca
skorlama sadece %16 yavaşladı. Yani zaman hesaplamaya değil, Spark'ın etrafındaki işe gidiyor: kullanıcı ve kitap
bloklarının cross join'i, shuffle ve her blokta sıralama.

**Yöntem 1: broadcast skorlama (kesin)** (`src/topk.py`, `src/10_fast_scoring.py`).
- Kitap vektörleri (2,34M × 32 float ≈ 300 MB) her worker'a **bir kez** gönderiliyor (broadcast).
- Her partition kendi kullanıcılarını numpy ile matris çarpımı yaparak skorluyor, en iyi 200'ü `argpartition` ile
  seçiyor (tam sıralama yok).
- Shuffle yok, sort yok. Sonuç Spark'ınkiyle birebir aynı (Gonca'nın denetimi: 100 kullanıcıda sıralı listeler
  aynı; %10'da Recall/MAP aynı).

**Yöntem 2: popüler adaylar.** Aynı yöntem, ama sadece kesimden önceki 62 günde en çok eklenen 20.000 kitap
üzerinde (kataloğun %0,85'i). İş miktarı 117 kat azalıyor. Neden doğruluk kaybı yok?

![Kapsama](figures/fig_coverage.png)

- ALS'nin kendi ilk 10'unun **%98,5'i** zaten bu 20.000 kitabın içinde. ALS neredeyse sadece güncel çoksatanları
  öneriyor. Bu yüzden Recall ve MAP aynı kalıyor.
- Ama kullanıcıların gerçekten eklediği kitapların sadece %48'i bu listede. Uzun kuyruğu ALS de popülerlik de
  bulamıyor. Bu, ALS'nin sınırı (graf yöntemine geçme nedenlerinden biri).

**Yöntem 3: sınırlı (bounded) skorlama: hem hızlı hem kesin.** Soru şuydu: "Sadece 20 bin popüler kitabı skorlamak
kabul edilebilir mi?" Recall/MAP aynı ama listeler %1,5 farklı. Kesin sonuç için:
1. Her kullanıcı popüler 20 bin kitapla skorlanıyor, raftaki kitaplar atlanıyor. s₁₀ = kullanıcının 10. en iyi skoru.
2. Nadir bir kitap v ancak u·v > s₁₀ ise ilk 10'a girebilir. Cauchy–Schwarz: u·v ≤ ‖u‖·‖v‖.
   Yani ‖v‖ ≤ s₁₀ / ‖u‖ olan hiçbir nadir kitap ilk 10'a giremez.
3. Nadir kitaplar uzunluklarına (‖v‖) göre bir kez sıralanıyor. Her kullanıcı için sadece ‖v‖ > s₁₀/‖u‖ olan baştaki
   kısım skorlanıyor.

Sonuç **matematiksel olarak kesin** (rastgele verilerde kaba kuvvetle test edildi). Kullanıcı başına ortalama 1.384
nadir kitap skorlanıyor: 2,32 milyonun %0,06'sı. Yani "çoğunlukla popüler kitaplar, nadir olanlar sadece gerektiğinde"
fikri tam olarak bu. Ayrıca raf filtresi worker içinde yapılıyor, 224 milyon satırlık eğitim verisiyle join
gerekmiyor.

![Skorlama süresi](figures/fig_scoring_time.png)

| Tüm veri, 291.641 kullanıcı | Çekirdek | Toplam skorlama | Recall@10 | MAP@10 | Kesin ilk 10 ile örtüşme |
|---|---|---|---|---|---|
| Laptop, Spark | 10 | 8.781 sn | 0,0086 | 0,0058 | |
| Dataproc 7 worker, Spark | 28 | 5.084 sn | 0,0085 | 0,0058 | |
| Kaggle, broadcast (4 koşu ort.) | 4 | 3.827 sn | 0,0085 | 0,0058 | %100 |
| Kaggle, popüler 20k (4 koşu ort.) | 4 | 448 sn | 0,0085 | 0,0058 | %98,5 |
| **Kaggle, sınırlı (kesin)** | 4 | **234 sn** | 0,0085 | 0,0058 | **%100** |

- Sınırlı skorlama, 28 çekirdekli cluster'dan **22 kat**, kesin broadcast'ten 18 kat, popüler-20k'dan 2,1 kat hızlı.
- Daha çeşitli: tüm ilk-10 listelerinde 9.120 farklı kitap (popüler-20k: 6.652).
- "Toplam" süreye raf filtresi ve değerlendirme de dahil (önceki Spark ölçümleri de böyle yapılmıştı, adil karşılaştırma).
- **Artık darboğaz eğitim:** Kaggle'da ALS eğitimi ortalama 48 dk, 7 worker'da 8 dk. Eğitim cluster'da iyi
  ölçekleniyor.

### 5.8 LSH: denendi, gerek kalmadı

Plan, ALS vektörlerini Euclidean'a dönüştürüp (Bachrach 2014) Spark LSH ile yaklaşık en yakın kitapları bulmaktı.
Poetry alt kümesinde LSH kitapların ~%11'ini aday tutuyordu. Tüm veride bu kullanıcı başına ~250 bin kitap demek,
popüler-20k'nın 12 katından fazla iş. %10 örneklemde Colab'da saatlerce bitmedi ve durduruldu. Sınırlı skorlama hem
kesin hem daha hızlı olduğu için LSH'ye gerek kalmadı.

### 5.9 Ölçekleme davranışı: veri boyutu, çekirdek sayısı, oturumlar arası fark (E10)

![Veri boyutu](figures/fig_data_curve.png)

- **Popüler-20k skorlama veriyle doğrusal büyüyor:** %10 → %50 (5 kat kullanıcı) süre 4,1 kat. İş = kullanıcı × 20.000.
- **Kesin broadcast veriden hızlı büyüyor:** 6,5 kat, çünkü hem kullanıcı hem kitap sayısı artıyor (%10'da 1,39M,
  %100'de 2,34M kitap). İş = kullanıcı × tüm kitaplar.
- **Eğitim veriden yavaş büyüyor:** 2,4 kat.
- Doğruluk her boyutta aynı.

![Çekirdekler](figures/fig_cores.png)

- 1 → 2 çekirdek: 1,4–1,9 kat hızlanma. 2 → 4 vCPU: hızlanma yok. Kaggle'ın 4 vCPU'su büyük olasılıkla 2 fiziksel
  çekirdek + hyper-threading (kontrol edilemedi).
- Bellek çekirdek sayısıyla büyüyor (her task kendi kopyasını tutuyor): 1 çekirdek 6 GB, 4 çekirdek 15,7 GB.
- **Sonuç:** hızlanma daha fazla çekirdekten değil, daha az iş yapmaktan geliyor. Yöntemlerin sıralaması her çekirdek
  sayısında aynı.
- **Oturumlar arası fark:** aynı iş bazı Kaggle oturumlarında 1,8–1,9 kat yavaş koştu. Aynı oturumdaki oranlar ise
  sabit (popüler-20k / broadcast: 8–9 kat). Bu yüzden mutlak süreler için ortalama ve aralık, hızlanma için aynı
  oturumdaki oran veriliyor. Recall/MAP her koşuda aynı (seed 42).

### 5.10 ALS popülerlikten iyi mi? (eşleştirilmiş test)

| Tüm veri, 291.641 kullanıcı | ALS | Popülerlik | Fark | p |
|---|---|---|---|---|
| Recall@10 | 0,00851 | 0,00938 | −%9,3 | 8e−10 |
| MAP@10 | 0,00577 | 0,00537 | +%7,5 | 1e−5 |

Popülerlik eklenen kitapların daha fazlasını buluyor, ALS isabetlerini daha üste koyuyor. %10 örneklemde MAP farkı
anlamlı değil (p = 0,42): **iki yöntemi ayırmak için tüm veri gerekiyor.** Bu da tüm veride koşmayı ucuzlatmanın
önemini gösteriyor. Kullanıcıların %89'unda iki yöntem aynı skoru alıyor (genelde 0).

### 5.11 ALS + popülerlik karışımı

İki sıralı listenin ağırlıklı reciprocal-rank birleşimi (RRF):
score(kitap) = (1 − λ) / (60 + ALS sırası) + λ / (60 + popülerlik sırası).
λ doğrulamada seçildi (λ = 0,6), test setinde bir kez kullanıldı.

| Tüm veri | Recall@10 | MAP@10 |
|---|---|---|
| ALS | 0,00851 | 0,00577 |
| Popülerlik | 0,00938 | 0,00537 |
| **Karışım (λ 0,6)** | **0,01131** | **0,00736** |

Popülerliğe göre +%21 / +%37, ALS'ye göre +%33 / +%28, hepsi p < 1e−60. Ek maliyet 94 sn. İki yöntem farklı
yerlerde yanılıyor: popülerlik "şu an trend olanı", ALS "kullanıcının zevkine uyanı" getiriyor.

### 5.12 Graf yöntemi: RP3β (en iyi model)

**Fikir.** Veri zaten bir graf: kullanıcılar ve kitaplar düğüm, her rafa ekleme bir kenar. "Benim okuduklarımı okuyan
insanlar başka neyi okudu?" sorusunu grafta üç adımlık bir rastgele yürüyüşle sorabiliriz:

**kullanıcı → okuduğu kitap → o kitabın diğer okurları → onların okuduğu kitap**

(Christoffel vd. 2015, Paudel vd. 2016.) Model eğitimi yok. Sadece seyrek matris çarpımı var.

**Formül** (`src/graph.py`):
- Yürüyüş kullanıcının **son 50 kitabından** başlıyor. r = kitabın yeniliği (0 = en son eklenen).
  Kitabın ağırlığı w_ui = (1/n_u)^α · 0,5^(r/15). Yani son kitaplar daha ağır sayılıyor (yarı ömür 15 kitap).
- Kitap i'den kitap j'ye benzerlik:
  S[i, j] = Σ_v (1/okur(i))^α · (1/kitap(v))^α, sonra deg(j)^β'ya bölünüyor.
  Toplam, hem i'yi hem j'yi son kitapları arasında bulunduran okurlar (v) üzerinden. okur(i): i'yi son kitapları
  arasında bulunduran kullanıcı sayısı. kitap(v): v'nin son kitap sayısı. deg(j): j'nin okur sayısı.
- **α** (0,35): adım olasılıklarını yumuşatıyor. Çok kitabı olan okurların etkisi çok küçülmüyor.
- **β** (0,5): popülerlik cezası. Herkesin okuduğu kitabın skoru deg(j)^β'ya bölünüyor. Yoksa her şey Harry Potter'a
  çıkardı.
- Her kitap için sadece en güçlü 400 komşu tutuluyor (seyreklik için). Hedef katalog: son 62 günün en popüler
  30.000 kitabı.
- **Skor:** score(u, j) = Σ_i w_ui · S[i, j]. Raftakiler çıkarılıyor, ilk 10 alınıyor. 10'dan az graf önerisi olan
  çok az kullanıcı (291.641'den 41'i) popülerlikle tamamlanıyor.

**Büyük veride nasıl çalışıyor (büyük veri tarafı):**
- Graf: 870.453 kullanıcı, 1.567.598 kaynak kitap, 34,7 milyon kenar (her kullanıcının son 50 kitabı).
- Spark: 224 milyon satırdan her kullanıcının son 50 kitabını window fonksiyonuyla çıkarıyor (`row_number` over
  user, tarih). Bu iki shuffle'lık iş, toplam sürenin yarısı.
- Driver (scipy): S = (adım 2) × (adım 3) seyrek matris çarpımı, 64 satırlık bloklar hâlinde, her satırda ilk 400
  komşu. Sonuç 157,6M sıfır olmayan değer (1,27 GB).
- Worker'lar: S broadcast ediliyor, her partition kendi kullanıcılarının skorunu seyrek çarpımla hesaplıyor ve raf
  filtresini kendi içinde yapıyor. ALS'deki sınırlı skorlamayla aynı tasarım.
- **Gonca'nın pilotundan farkı:** pilot tüm rafları driver'a topluyordu. Bu 291 bin kullanıcıda belleğe sığmaz.
  Ayrıca iki yeni seçenek eklendi: yürüyüşün her son kitaptan başlayabilmesi (`start=all`) ve yenilik ağırlığı
  (`decay`). `start=popular, decay=0` ile sonuç Gonca'nın pilotuyla birebir aynı (sentetik veride kontrol edildi).

**Ayar (her seferinde bir ayar, %10 doğrulama dönemi, MAP@10):**

![Graf ayarı](figures/fig_graph_tuning.png)

- **Tur 1:** pilot 0,0124 → 0,0173 (+%40). En büyük kazanç **sadece son 50 kitabı kullanmak** (0,0128 → 0,0156):
  birinin son haftalarda okudukları, tüm rafından çok daha iyi tahmin ediyor. Sonra yenilik ağırlığı (0,0171) ve
  yürüyüşün her kitaptan başlaması (0,0173).
- **Tur 2:** tur 1'in en iyi değerleri grid kenarındaydı, etrafı arandı: α 0,35, β 0,5, yarı ömür 15, 400 komşu,
  30 bin katalog: 0,0210 (+%21).
- Tur 2 tüm veride daha az kazandırdı (+%2,6 Recall, +%6,2 MAP; %10 testte +%16 / +%23). Örneklemde ayarlanan
  değerler tüm veriye kısmen taşınıyor. Tüm veride graf zaten daha yoğun. Adım başı kazanç %1–4'e düştüğü için ayar
  burada durdu.

**Sonuçlar (tüm veri, 291.641 kullanıcı):**

![Doğruluk](figures/fig_accuracy.png)

| Yöntem | Recall@10 | MAP@10 | Farklı kitap (çeşitlilik) |
|---|---|---|---|
| Popülerlik | 0,00938 | 0,00537 | 71 |
| ALS | 0,00851 | 0,00577 | 9.040 |
| ALS + popülerlik | 0,01131 | 0,00736 | |
| Graf, tur 1 | 0,02979 | 0,01977 | 19.220 |
| **Graf, tur 2 (final)** | **0,03056** | **0,02100** | **26.914** |

- Tur 1 ile: Recall popülerliğe göre +%218, ALS'ye göre +%250, karışıma göre +%163. MAP +%268 / +%243 / +%169.
  Altı eşleştirilmiş testin hepsinde p ≈ 0 (t = 81–103).
- **Graf + ALS birleşimi yardımcı olmuyor:** doğrulama λ = 1'i, yani sadece grafı seçti. ALS grafın zaten bildiği
  dışında bir şey eklemiyor.
- **Çeşitlilik:** 26.914 farklı kitap; ALS'nin 3, popülerliğin 380 katı.

**Hız (tüm veri, tek 4-vCPU Kaggle oturumu):**

| Aşama | Graf tur 1 | Graf tur 2 | ALS |
|---|---|---|---|
| Popüler liste | 9 sn | 13 sn | |
| Son kitaplar + raflar (Spark) | 308 sn | 487 sn | |
| Model: graf kurulumu (scipy) / ALS eğitimi | 126 sn | 216 sn | 1.972–2.942 sn |
| Skorlama + raf filtresi (worker) | 171 sn | 367 sn | 234 sn (sınırlı) |
| **Toplam** | **623 sn** | **1.094 sn** | **≈ 2.200–3.200 sn** |
| En yüksek RAM | 14,2 GB | 16,9 GB | |

![Hız ve doğruluk](figures/fig_speed_accuracy.png)

### 5.13 Sadece "serinin sonraki kitabı" mı? (seri kontrolü)

Örneklerde graf çoğunlukla okunan serinin sonraki ciltlerini öneriyordu. Bu bir hoca sorusu olabilir: "Model sadece
seri devamını mı buluyor?" Ölçtük (`src/series_map.py`, `src/15_series.py`):

- **Seri haritası:** veri setinin seri ID'leri ciltleri birbirine bağlamıyor (her ID bir eserin baskıları). Seriler
  (seri adı, ilk yazar) ile yeniden kuruldu: 2–100 eserli 82.922 seri, 665.846 kitap.
- Test kitaplarının **%11'i** kullanıcının başladığı bir serinin devamı. Kullanıcıların %39'unda en az bir tane var.

| Tüm veri | Recall@10 | MAP@10 | İsabetlerde seri kitabı payı |
|---|---|---|---|
| Popülerlik | 0,00938 | 0,00537 | %5,7 |
| Seri kuralı (model yok: okunmamış sonraki ciltler) | 0,01965 | 0,01654 | %97 |
| Graf, seri kitapları çıkarılmış | 0,02094 | 0,01321 | %0 |
| Graf (final) | 0,03056 | 0,02100 | %36,6 |
| **Graf + seri kuralı (λ 0,3)** | **0,03132** | **0,02197** | |

- **Seriler sinyalin büyük parçası:** modelsiz bir seri kuralı popülerliği, ALS'yi ve karışımı geçiyor.
- **Ama graf sadece seri değil:** tüm seri kitapları çıkarılınca bile popülerliğin +%123 / +%146 üstünde ve
  isabetlerinin %78'ini koruyor. Graf seri kuralını da geçiyor (+%56 Recall, +%27 MAP).
- Graf + seri kuralı küçük ama anlamlı bir kazanç veriyor (+%2,5 / +%4,6, p < 1e−14).

### 5.14 Cold-start kullanıcılar

Geçmişi olmayan kullanıcılara popülerlik önerildi (`src/12_cold_start.py`):

| Örneklem | Kullanıcı | Recall@10 | MAP@10 |
|---|---|---|---|
| %10 | 538 | 0,0255 | 0,0225 |
| %100 | 5.636 | 0,0215 | 0,0259 |

Yeni kullanıcılar trendleri takip ediyor: popülerliğin MAP'i onlarda, geçmişi olanlardakinin ~5 katı.

---

## 6. Bir örnek: model bir kullanıcı için nasıl karar veriyor?

Final graf ayarı tüm veride yeniden kuruldu (Kaggle `beyond-ratings-explain`, `src/16_explain.py`; matris tur 2
ile birebir aynı: 157.561.745 sıfır olmayan değer). Sonra gerçek test kullanıcılarından belirli bir sırayla
(rafında 20–300 kitap olan, `xxhash64(user_id)` sırasıyla ilk kullanıcılar) 228'i skorlandı. 40'ının ilk 10'unda
gerçekten eklediği bir kitap var. Her isabet için hangi son kitabın skora ne kadar katkı yaptığı ve kaç ortak okurun
bu yolu kurduğu hesaplandı. 40 kullanıcının hepsi: [results/explain_interactions_p100_named.md](../results/explain_interactions_p100_named.md).

**Ana örnek: kullanıcı 292802** (rafta 163 kitap, testte 1 kitap ekledi).

![Örnek kullanıcı](figures/fig_example_user.png)

- Son kitapları: *Exit West, Home Fire, Elmet, Solar Bones, Autumn, Reservoir 13*… Bunların altısı da **2017 Booker
  Ödülü uzun listesinde**.
- Grafın ilk 10'u: *Days Without End, Lincoln in the Bardo, The Ministry of Utmost Happiness, 4 3 2 1, Swing Time,
  The Underground Railroad*… Bunların altısı da aynı uzun listede. Kullanıcı test döneminde **The Ministry of Utmost
  Happiness**'ı ekledi: grafın 3. önerisi.
- Modele hiçbir ödül, tür ya da yazar bilgisi verilmedi. "Booker uzun listesini okuyan okur" kavramını sadece
  birlikte okunma ilişkilerinden buldu. Popülerliğin listesi (*The Gentleman's Guide to Vice and Virtue, The Hate U
  Give, Final Girls, Harry Potter*…) bu kullanıcı için hiçbir isabet bulmadı.
- Skorun nereden geldiği: *Exit West* %19, *Home Fire* %15, *Reservoir 13* %12, *Elmet* %11, *Solar Bones* %10.
  Kalan %33 diğer 45 son kitaptan. En son eklenen kitap en çok katkı yapıyor (yenilik ağırlığı).

**Grafın bir parçası:** en güçlü yol.

![Graf parçası](figures/fig_graph_piece.png)

- *Exit West*'i son 50 kitabı arasında bulunduran 5.820 okur var, *The Ministry of Utmost Happiness*'ı bulunduran 4.056.
  **442 okurun ikisi de var.** Yürüyüş bu 442 okur üzerinden geçiyor: kullanıcı → Exit West → bu okurlar → The
  Ministry of Utmost Happiness.
- Her okurun katkısı (1/okurun kitap sayısı)^α ile küçülüyor. Hedef kitabın skoru popülerliğine göre deg(j)^β ile
  bölünüyor. Bu yüzden 4.056 okurlu bir kitap, 50.000 okurlu bir çoksatanın önüne geçebiliyor.

**İkinci örnek, seri: kullanıcı 342490.** En son eklediği kitap *Red Rising* (#1). Grafın 1. önerisi *Golden Son*
(#2), 5. önerisi *Morning Star* (#3). Kullanıcı ikisini de test döneminde ekledi. Skorun %82'si tek bir kitaptan
geliyor: *Red Rising*. İki kitabı da son kitapları arasında bulunduran 2.770 okur var. Listenin geri kalanı benzer
fantastik serilerin ilk kitapları (*Mistborn, The Way of Kings, The Lies of Locke Lamora*).

**Sunumda nasıl anlatılır:** "Model bu kullanıcının Booker adaylarını okuduğunu bilmiyor. Exit West'i okuyan 5.820
kişiden 442'si The Ministry of Utmost Happiness'ı da okumuş. Graf bu çizgiyi çekiyor ve kullanıcı o kitabı gerçekten
ekliyor." Bu, hem yöntemin nasıl çalıştığını hem de ALS'den neden iyi olduğunu tek slaytta gösteriyor.

*Kontrol için not:* uzun liste bilgisi modelden değil, bizim yorumumuz. 2017 listesi: 4 3 2 1, Days Without End,
History of Wolves, Exit West, Solar Bones, Reservoir 13, Elmet, The Ministry of Utmost Happiness, Lincoln in the
Bardo, Home Fire, Autumn, Swing Time, The Underground Railroad. Sunumdan önce resmî listeden bir kez kontrol edin.

---

## 7. Final sonuçlar ve değerlendirme

**Doğruluk (tüm veri, 291.641 test kullanıcısı):**

| Yöntem | Recall@10 | MAP@10 | Popülerliğe göre |
|---|---|---|---|
| Popülerlik | 0,00938 | 0,00537 | – |
| Implicit ALS (rank 32, α 10) | 0,00851 | 0,00577 | −%9 / +%7 |
| ALS + popülerlik | 0,01131 | 0,00736 | +%21 / +%37 |
| **Graf RP3β (final)** | **0,03056** | **0,02100** | **+%226 / +%291** |
| Graf + seri kuralı | 0,03132 | 0,02197 | +%234 / +%309 |

**Süre (tüm veri):**

| İş | Önce | Sonra | Kazanç |
|---|---|---|---|
| Okuma (group-by) | 260 sn (gzip) | 1,72 sn (Parquet) | ~150× |
| Tüm kullanıcılara ALS önerisi | 5.084 sn (28 çekirdek cluster) | 234 sn (4 vCPU, kesin) | 22× |
| ALS uçtan uca | ~93 dk (7 worker) | ~53 dk (tek makine) | |
| En iyi model uçtan uca | – | 1.094 sn (graf, 4 vCPU) | ALS'den ~3× hızlı |

**Değerlendirme cümlesi:** En iyi modelimiz hem en doğru hem en hızlı olanı. Büyük veri kazancı "daha çok makine"
den değil, **daha az ve doğru iş yapmaktan** geldi: sütun bazlı format, broadcast + yerel hesap (shuffle yok),
matematiksel sınırla budama ve seyrek graf.

---

## 8. Karşılaştığımız zorluklar ve çözümler

| Zorluk | Ne oldu | Çözüm |
|---|---|---|
| gzip bölünemiyor | 11,5 GB tek task ile okunuyordu | Bir kez Parquet'e çevirme, yıl bazında bölümleme |
| Laptop tüm veride çöktü | 14 GB bellekle ALS eğitimine bellek yetmedi | 18 GB + 20 block; sonra Kaggle (30 GB) |
| Skorlama sürenin %90'ı | Spark'ın cross join + shuffle + sort'u | Broadcast + numpy + argpartition; popüler adaylar; Cauchy–Schwarz sınırı |
| "Sadece 20 bin kitap" adil mi? | Listeler %1,5 farklı | Sınırlı skorlama: kesin ve daha hızlı |
| Google Cloud kredisi bitti | Yeni hesap ön ödeme istedi | Ücretsiz Kaggle CPU defterleri (internetsiz: PySpark wheel'i ayrı dataset'ten) |
| Kaggle hızı oturumdan oturuma değişiyor | Aynı iş 1,9× yavaş | Aynı oturumda oran; 3–4 tekrar; CPU modeli kaydı; ağır koşular tek başına |
| Colab yavaş (2 çekirdek) | Ağırlık denemesinin her koşusu ~2 saat, %86'sı Spark skorlaması | Sadece doğrulama denemeleri orada; ağır işler Kaggle'da |
| LSH çok yavaş | %10'da saatlerce bitmedi | Daha basit ve kesin yöntemler |
| Pilot graf driver belleğine sığmazdı | 291 bin kullanıcının rafı driver'da | Skorlama ve raf filtresi worker'larda, S broadcast |
| Seri ID'leri ciltleri bağlamıyor | Harry Potter 1 ve 2 farklı seri ID'si | (seri adı, ilk yazar) ile yeni seri haritası |
| Kaggle `.gz` dosyasını açtı | Seri dosyası bulunamadı, iş durdu | Script hem `.csv.gz` hem `.csv` kabul ediyor |
| Test sızıntısı riski | Ayar seçiminde, sinyallerde | Doğrulama dönemi; sinyal sadece `date_updated` kesimden önceyse |

---

## 9. Bulgularımız (sunumun ana mesajları)

1. **Büyük veride darboğaz beklediğin yerde olmayabilir: ölç.** Eğitimi dağıtmaya odaklanmıştık. Asıl süre öneri
   üretimindeydi.
2. **Doğru algoritma donanımı yener.** Tek 4-vCPU makine, kesin sonuçla 28 çekirdekli cluster'dan 22 kat hızlı.
   Çekirdek sayısını 2'den 4'e çıkarmak bir şey kazandırmadı; işi 100 kat azaltmak kazandırdı.
3. **Davranış sinyalleri (okundu, puan, yorum) rafa eklemeyi tahmin etmeye yardım etmiyor.** Hedef davranış
   (keşfetmek, "to-read") ile sinyal (okumak, değerlendirmek) farklı.
4. **ALS, popülerliği zor geçiyor.** Önerilerinin %98,5'i güncel çoksatanlar. Uzun kuyruğu bulamıyor.
5. **Graf yapısını kullanmak doğruluğu 3 katına çıkardı.** Hem eğitimsiz hem daha hızlı. En büyük etken: kullanıcının
   **son** kitapları.
6. **Kazancın bir kısmı seri devamından geliyor, ama hepsi değil.** Seri kitapları çıkarılınca bile graf
   popülerliğin 2 katından fazla.
7. **Örneklemde ayarlamak tüm veriye kısmen taşınıyor** (%10 testte +%23, tüm veride +%6). Tüm veride koşmak
   önemli: bazı farklar sadece tüm veride anlamlı çıktı.

---

## 10. Sınırlar (dürüstçe söylenecekler)

- **Gerçek bir cluster'da yeni yöntemler ölçülemedi** (Google Cloud ön ödeme istedi). Cluster sayıları, kredi bitmeden
  önceki Spark skorlamasına ait. Hızlanmalar tek makinede ölçüldü.
- **Graf kurulumu driver'da.** 1,27 GB matris için sorun değil. Çok daha büyük veride dağıtık seyrek çarpım
  (blok blok Spark'ta) gerekir.
- **Kaggle'ın CPU'su değişken** ve 4 vCPU büyük olasılıkla 2 fiziksel çekirdek. Mutlak süreler ±%90 oynayabiliyor;
  oranlar sağlam.
- **Ayarlar %10 örneklemde yapıldı.** Tüm veride ayar daha pahalı ve kazanç daha azdı.
- **Ağırlıklar sadece üç set denendi.** Belki başka bir kombinasyon işe yarar, ama eğilim tutarlı (hepsi kötü).
- **Metrikler küçük sayılar** (0,01–0,03). Bu bu görevin doğası (2,3 milyon kitaplık katalog). Göreli farklar ve
  anlamlılık testleri asıl kanıt.

---

## 11. Olası sorular ve cevaplar

**Veri ve değerlendirme**
- *Neden rastgele değil zamana göre ayırdınız?* Gerçek kullanım geçmişten geleceği tahmin etmek. Rastgele ayrım
  gelecekteki eklemeleri eğitime sızdırır ve sonucu iyimser yapar.
- *Neden 1 Eylül?* Veri 5 Kasım 2017'de bitiyor. İki aylık test, 4,99 milyon ekleme. Ocak zirvesi gibi olağan dışı bir
  ay içermiyor.
- *MAP@10 ile Recall@10 farkı?* Recall kaç tanesini bulduğunu, MAP bunları kaçıncı sıraya koyduğunu da ölçer.
- *Sayılar neden bu kadar küçük?* 2,34 milyon kitaptan 10 seçiyoruz. Rastgele tahmin ~10/2,3M. Popülerlik bile
  güçlü bir çıta. Önemli olan göreli fark ve anlamlılık.
- *Cold-start kullanıcılara ne oluyor?* Popülerlik. Ayrı raporlandı. Onlarda popülerlik daha da iyi çalışıyor.
- *Test verisine bakarak ayar yaptınız mı?* Hayır. Her ayar Temmuz–Ağustos doğrulama döneminde seçildi, test bir kez
  çalıştırıldı.
- *Farklar anlamlı mı?* 291.641 kullanıcıda eşleştirilmiş bootstrap (1.000 tekrar) ve t-testi. Graf için t = 81–103.

**ALS ve hızlı skorlama**
- *Implicit ALS nedir?* Kullanıcı ve kitaplara 32 boyutlu vektörler öğrenen matris ayrıştırma. Eklenmeyen her kitabı
  düşük güvenli bir "hayır" sayar. Alternating least squares ile kapalı formda çözülür, Spark'ta bloklarla paralel.
- *Broadcast neden hızlı?* Spark'ın yöntemi kullanıcı ve kitap bloklarını cross join yapıp shuffle ediyor ve
  sıralıyor. Biz kitap matrisini bir kez her worker'a gönderip yerel numpy matris çarpımı yapıyoruz; ağ trafiği ve
  sıralama yok.
- *Sınırlı skorlama neden kesin?* Cauchy–Schwarz: u·v ≤ ‖u‖‖v‖. Bir kitabın skoru bu üst sınırı geçemez. Üst sınırı
  10. skordan küçükse o kitap ilk 10'a giremez, skorlamaya gerek yok.
- *Neden 20.000 kitap?* ALS'nin ilk 10'unun %98,5'i orada. 50 bin %99,6 veriyor ama zaman kazancı azalıyor.
  Sınırlı yöntem zaten geri kalanı kesin olarak kontrol ediyor.
- *LSH neden kullanılmadı?* Denendi. Kullanıcı başına çok aday tutuyordu ve yaklaşık sonuç veriyordu. Sınırlı skorlama
  hem kesin hem daha hızlı.
- *Neden rank 32?* Rank 64 biraz daha iyi ama popülerlikten anlamlı farklı değil ve eğitimi iki kat uzun.

**Graf yöntemi**
- *RP3β'yı bir cümlede anlat.* "Senin son okuduklarını okuyan insanların okuduğu, ama herkesin okumadığı kitaplar."
- *α ve β ne yapıyor?* α adım olasılıklarını yumuşatıyor (1/derece)^α. β popüler kitapları cezalandırıyor:
  skor deg(j)^β'ya bölünüyor.
- *Neden eğitim yok?* Benzerlik doğrudan sayımlardan (birlikte okunma) hesaplanıyor. Gradyan veya iterasyon yok, tek
  bir seyrek matris çarpımı.
- *Neden ALS'den iyi?* ALS her kullanıcıyı 32 sayıyla özetliyor; bu ortalama bir zevk ve çoksatanlara kayıyor. Graf
  kullanıcının son kitaplarına doğrudan bakıyor ve somut "birlikte okunma" ilişkilerini kullanıyor (ör. serinin sonraki
  cildi, aynı yazarın diğer kitabı, aynı türün yeni çıkanı).
- *Graf tek makinede mi?* Matris driver'da kuruluyor (1,27 GB). Son kitapları çıkarma (224M satır) ve skorlama Spark'ta
  dağıtık. Daha büyük veri için matris çarpımı Spark'ta bloklara bölünebilir.
- *Sadece seri devamı mı buluyor?* Hayır: seri kitapları çıkarılınca bile popülerliğin 2,2 katı Recall, isabetlerinin
  %78'i kalıyor.
- *Graf ile ALS'yi birleştirdiniz mi?* Evet. Doğrulama "sadece graf"ı seçti: ALS katkı yapmıyor.

**Büyük veri ve ölçekleme**
- *Cluster kullanmadınız mı?* Kullandık: Dataproc'ta 2/4/7 worker ölçüldü (E6, E8). Krediden sonra yeni yöntemleri
  tek makinede ölçtük ve tek makinenin cluster'ı nasıl geçtiğini gösterdik. Eğitim gibi ölçeklenen adımlar için
  cluster hâlâ faydalı (8 dk vs 48 dk).
- *4 çekirdek neden 2'den hızlı değil?* Büyük olasılıkla 4 vCPU = 2 fiziksel çekirdek + hyper-threading. Hesap yoğun
  kısım biraz kazanıyor, gerisi kazanmıyor.
- *Süreler güvenilir mi?* Aynı oturumda tekrarların sapması %1–8. Oturumlar arası 1,9 kata kadar fark var. Bu yüzden
  aynı oturumdaki oranları ve 3–4 tekrarın aralığını veriyoruz.
- *Parquet neden bu kadar hızlı?* Sütun bazlı (sadece gereken sütunlar), sıkıştırılmış, bölünebilir (paralel okuma)
  ve önceden tiplenmiş (JSON ayrıştırma yok).

---

## 12. 12 dakikalık sunum için önerilen akış

| Dakika | Slayt | Ana mesaj | Grafik |
|---|---|---|---|
| 0–1 | Problem | 228M ekleme, sonraki kitabı tahmin; neden zor | Pipeline |
| 1–2,5 | Veri | Long tail, %54 puansız, okunma oranı düşüyor | EDA grafikleri |
| 2,5–3,5 | Değerlendirme | Zaman ayrımı, doğrulama, Recall/MAP, paired test | `fig_split` |
| 3,5–4,5 | Proposal ve ağırlıklı ALS | Önerdik, ölçtük, işe yaramadı | Ağırlık tablosu |
| 4,5–7 | Skorlama darboğazı | %90 skorlama → broadcast → popüler adaylar → sınırlı (Cauchy–Schwarz) | `fig_coverage`, `fig_scoring_time` |
| 7–8 | Ölçekleme | Veri boyutu, çekirdekler, cluster karşılaştırması | `fig_data_curve`, `fig_cores` |
| 8–10,5 | Graf RP3β | Fikir, örnek kullanıcı, ayar, sonuç | Örnek figürleri, `fig_graph_tuning`, `fig_accuracy` |
| 10,5–11,5 | Seri kontrolü + final karşılaştırma | Sadece seri değil; hem hızlı hem doğru | `fig_speed_accuracy` |
| 11,5–12 | Bulgular | 3 cümle | |

Her üyenin bir bölümü anlatması iyi olur. Soru-cevapta konuşan, o bölümün sahibi olur.

---

## 13. Sözlük

| Terim | Anlamı |
|---|---|
| Implicit feedback | Açık puan yerine davranış (rafa ekleme). "Eklememek" beğenmemek demek değil. |
| ALS | Alternating Least Squares: kullanıcı/kitap vektörlerini sırayla çözen matris ayrıştırma |
| Rank | ALS vektörlerinin boyutu (32) |
| Broadcast | Spark'ta bir değişkenin her worker'a bir kez gönderilmesi |
| Shuffle | Verinin anahtara göre worker'lar arasında yeniden dağıtılması (pahalı: ağ + disk) |
| Partition | Verinin paralel işlenen parçası |
| Top-K / argpartition | En büyük K değeri tam sıralama yapmadan bulmak (O(n)) |
| Cauchy–Schwarz | u·v ≤ ‖u‖‖v‖ |
| RP3β | Popülerlik cezalı 3 adımlı rastgele yürüyüş öneri yöntemi |
| RRF | Reciprocal Rank Fusion: iki sıralamayı 1/(60 + sıra) ile birleştirme |
| Paired bootstrap | Aynı kullanıcılar üzerindeki farkları yeniden örnekleyerek güven aralığı |
| Cold-start | Hiç geçmişi olmayan kullanıcı |
| Long tail | Az sayıda popüler öğe ve çok sayıda nadir öğe dağılımı |

---

## 14. Kim ne yaptı

| | Proposal + interim | Final aşaması |
|---|---|---|
| **Büşra** | Spark ve Google Cloud kurulumu, veri indirme, Parquet dönüşümü, cluster ölçekleme (E1, E6) | Kaggle çalışma düzeni, hızlı skorlama (broadcast, popüler, sınırlı), ölçek eğrisi, çekirdek testi, anlamlılık, karışım, grafın tüm veriye ölçeklenmesi ve ayarı, seri kontrolü, örnekler |
| **Sude** | Zaman ayrımı, değerlendirme kodu, ALS modelleri ve ayar (E4, E5, E7) | *(Sude kendi final katkılarını buraya yazsın)* |
| **Gonca** | EDA ve grafikler, okuma benchmark'ı, Spark ayar karşılaştırması (E2, E3, E8) | Graf yöntemi RP3β pilotu (%10, doğrulama + test), Spark/broadcast doğruluk denetimi, birim testleri |

---

## 15. Dosya haritası

| Ne | Nerede |
|---|---|
| Tüm sonuç tabloları | `results/RESULTS_KAGGLE.md` |
| Ham ölçümler | `results/metrics.jsonl` (laptop, Dataproc), `metrics_kaggle.jsonl`, `metrics_colab.jsonl` |
| Parquet + split | `src/01_convert_to_parquet.py`, `src/04_split_and_popularity.py`, `src/evaluation.py` |
| ALS + ayar | `src/05_als.py`, `src/06_tune_als.py` |
| Hızlı skorlama | `src/topk.py`, `src/10_fast_scoring.py` |
| Anlamlılık, kapsama, karışım | `src/11_analysis.py`, `src/analysis_statistics.py` |
| Graf | `src/graph.py`, `src/14_graph.py` (Gonca'nın pilotu: `src/13_graph_rp3b.py`, `src/rp3b_core.py`) |
| Seri kontrolü | `src/series_map.py`, `src/15_series.py` |
| Örnek açıklama | `src/16_explain.py`, `report/explain_figures.py` |
| Kaggle koşuları | `kaggle/run_kaggle.py`, `kaggle/push.sh` |
| Bu belgenin grafikleri | `report/presentation_figures.py` → `docs/figures/` |
