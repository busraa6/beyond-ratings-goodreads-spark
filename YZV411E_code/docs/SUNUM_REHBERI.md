# Beyond Ratings: Sunum Hazırlık Rehberi

*YZV411E Big Data Analytics · Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan · Aralık 2026*

Bu belge, sunumdan önce üçümüzün de projenin her ayrıntısını aynı şekilde bilmesi için yazıldı. Problemi, veriyi,
kullandığımız yöntemleri, adım adım yaptıklarımızı, sonuçları, zorlukları ve olası soruların cevaplarını içeriyor.
İngilizce sürümü: PRESENTATION_GUIDE.

- **Ana mesaj:** 228 milyon satırlık bir veride büyük veri problemini nasıl ele aldık: önce nerede zaman kaybettiğimizi
  ölçtük, sonra işi azaltan yöntemlerle çözdük.
- Tüm sayılar ölçüm dosyalarından geliyor (`results/metrics*.jsonl`). Okunur tablolar:
  `results/RESULTS_KAGGLE.md`.
- Grafikler sunumda doğrudan kullanılabilsin diye İngilizce (`docs/figures/`).
- Sunum: 12 dakika anlatım + 5 dakika soru; proje notunun %70'i. Ölçütler: içerik, anlatım, süre, soru-cevap,
  teknik derinlik, sayısal sonuçlar.

---

## 0. Özet: büyük veri problemi ve çözümümüz

Goodreads kullanıcılarının **bir sonraki rafa ekleyeceği kitabı** tahmin ediyoruz: 228,6 milyon rafa ekleme,
876 bin kullanıcı, 2,36 milyon kitap. Bu ölçekte üç darboğazla karşılaştık ve her birini ölçüp çözdük:

![Büyük veri problemi](figures/fig_bigdata.png)

1. **Okuma:** 11,5 GB'lık sıkıştırılmış JSON bölünemiyor, tek bir task ile okunuyor. Bir kez sütun bazlı Parquet'e
   çevirdik: aynı sorgu 260 saniyeden 1,7 saniyeye indi.
2. **Skorlama:** Her kullanıcıya 10 kitap önermek 6,8 × 10¹¹ skor demek. Spark'ın hazır fonksiyonu toplam sürenin
   ~%90'ını alıyordu. Kendi yöntemlerimizle (broadcast + matematiksel sınır) tüm kullanıcıların önerileri 28 çekirdekli
   cluster'da 5.084 saniyeden, tek bir 4 çekirdekli makinede **234 saniyeye** indi. Sonuç birebir aynı.
3. **Model:** ALS popülerliği zor geçiyordu. Verinin graf yapısını kullanan bir rastgele yürüyüş (RP3β) ALS'nin 3,6
   katı doğruluk verdi ve 3 kat daha hızlı (model eğitimi yok).

| Tüm veri, 291.641 test kullanıcısı | Popülerlik | ALS | **Graf (RP3β)** |
|---|---|---|---|
| Recall@10 | 0,0094 | 0,0085 | **0,0306** |
| MAP@10 | 0,0054 | 0,0058 | **0,0210** |
| Uçtan uca süre, tek 4-vCPU makine | – | ~3.176 sn | **1.094 sn** |

Proposal'daki asıl fikir (okuma, puan ve yorum sinyalleriyle ağırlıklandırılmış ALS) test edildi ve **işe
yaramadı**. Bu da bir bulgu: tahmin ettiğimiz davranış (yeni kitap keşfetmek) ile bu sinyaller farklı.

---

## 1. Problem

**Görev:** Kullanıcının 1 Eylül 2017'ye kadarki raf geçmişine bakarak sonraki iki ayda rafına ekleyeceği
kitapları tahmin etmek. Her kullanıcıya 10 öneri veriyoruz ve kaç tanesini gerçekten eklediğini ölçüyoruz.

**Neden zor?**
- **Katalog çok büyük:** 2,34 milyon kitaptan 10 tanesini seçiyoruz.
- **Veri çok dengesiz (long tail):** kitapların en popüler %1'i tüm eklemelerin %53'ünü alıyor. "Herkese
  çoksatanları öner" (popülerlik) bu yüzden çok güçlü bir rakip.
- **Açık puan neredeyse yok:** eklemelerin %54'ü puansız. Elimizde sadece "rafa ekledi" bilgisi var (implicit
  feedback). Bir kitabı eklememek, beğenmemek demek değil.

**Neden büyük veri?**
- Ana dosya 11,5 GB gzip JSON. gzip bölünemediği için Spark onu **tek bir task** ile, tek çekirdekte okuyor.
- 228 milyon satırda eğitim, join ve pencere (window) işlemleri tek makinede bellek ve zaman sınırına dayanıyor.
- En ağır kısım **skorlama:** 291.641 test kullanıcısı × 2,34 milyon kitap = **6,8 × 10¹¹ skor**, her biri 32
  boyutlu bir iç çarpım.

---

## 2. Veri seti

**Kaynak:** UCSD Goodreads veri seti (Wan & McAuley, RecSys 2018; Wan vd., ACL 2019). 2017'de herkese açık
raflardan toplandı.

| Dosya | Boyut | Ne için |
|---|---|---|
| `goodreads_interactions_dedup.json.gz` | 11,5 GB (gzip) | Ana veri; tarih bilgisi olan tek etkileşim dosyası |
| `book_id_map.csv`, `user_id_map.csv` | 38 + 35 MB | Metin ID'leri Spark ALS'nin istediği tam sayılara çevirmek için |
| `goodreads_books.json.gz` | 2,1 GB (gzip) | Kitap adı, yazar, seri: sadece örnekler ve seri haritası için, model girdisi değil |

**Temel sayılar:**

| Ölçü | Değer |
|---|---|
| Etkileşim (rafa ekleme) | 228.648.342 |
| Kullanıcı / kitap | 876.145 / 2.360.650 |
| Okunmuş / puanlanmış / yorumlanmış | %49,0 / %45,7 / %7,1 |
| Test döneminde (1 Eylül – 5 Kasım 2017) ekleme | 4.990.737 |
| Medyan ekleme: kullanıcı başına / kitap başına | 100 / 9 |

### Parquet'e çevirdiğimiz yapı

Ham JSON bir kez okunup aşağıdaki şemayla Parquet'e yazıldı (`src/01_convert_to_parquet.py`). Veri `date_added`
yılına göre klasörlere bölündü: `interactions/year=2007/ … year=2017/part-*.snappy.parquet` (snappy sıkıştırma,
toplam 5,68 GB, 1.306 dosya). `year` klasör adında duruyor, dosyaların içinde değil.

| Sütun | Tip | Anlamı | Nasıl kullandık |
|---|---|---|---|
| `user_id` | int32 | Kullanıcı (metin ID'den çevrildi) | ALS ve graf |
| `book_id` | int32 | Kitap (metin ID'den çevrildi) | ALS ve graf |
| `date_added` | timestamp | Rafa ekleme zamanı | Zaman ayrımı, son kitaplar, popülerlik |
| `is_read` | bool | Okundu mu | Ağırlıklı ALS |
| `rating` | int32 | 0–5 yıldız, 0 = puansız | Ağırlıklı ALS (puan ≥ 4) |
| `is_reviewed` | bool | Yorum var mı (yorum metni atıldı) | Ağırlıklı ALS |
| `date_updated` | timestamp | Son güncelleme | Sızıntı kontrolü |
| `read_at` | timestamp | Okuma tarihi | – |

Parquet'ten gerçek satırlar (kitap adı Parquet'te yok, okunabilirlik için eklendi):

| user_id | book_id | (kitap) | date_added | is_read | rating | is_reviewed | date_updated |
|---|---|---|---|---|---|---|---|
| 846739 | 821 | *1984* | 2017-01-26 04:46 | true | 0 | false | 2017-01-26 04:47 |
| 147560 | 1312 | *Big Little Lies* | 2017-03-28 19:55 | true | 4 | false | 2017-04-17 14:43 |
| 367180 | 1402 | *The Book Thief* | 2017-06-02 08:13 | false | 0 | false | 2017-06-02 08:13 |
| 297951 | 944 | *Harry Potter and the Half-Blood Prince* | 2017-02-26 23:08 | false | 0 | false | 2017-02-26 23:08 |
| 208942 | 1402 | *The Book Thief* | 2017-09-20 14:24 | true | 2 | false | 2017-09-20 14:24 |

Son satır test dönemine düşüyor (1 Eylül sonrası): bu bir **tahmin hedefi**. Diğerleri eğitim verisi.

### Keşifsel analizden sunuma girecek bulgular

![Aylık eklemeler](figures/fig_eda_months.png)

- 2012'den sonra ayda ~3 milyon ekleme var ve her Ocak bir zirve yapıyor (yeni yıl okuma hedefleri). Test dönemimiz
  (Eylül–Ekim) Ocak içermiyor, yani "normal" aylar.
- **Okunmuş oranı düşüyor:** 2009'da eklemelerin %74'ü okunmuştu, 2017'de %31'i. Son eklemelerin çoğu "to-read"
  rafında. Bu, okuma sinyalinin yeni eklemeleri tahminde zayıf kalacağını önceden gösteriyordu.

![Long tail](figures/fig_long_tail.png)

- **Long tail:** kitapların en popüler %1'i tüm eklemelerin %53'ünü alıyor. Bu hem popülerliği güçlü yapıyor hem
  de Spark'ta bazı blokların çok büyümesine (data skew) yol açıyor.

---

## 3. Kullandığımız yöntemler ve teknikler

Bu bölüm sunumda soru gelebilecek her tekniği sırayla açıklıyor. Sonuçlar bölüm 6'da.

### 3.1 Spark temelleri: neden önemli?

Spark veriyi **partition** denen parçalara bölüp **worker**'larda paralel işler. **Driver** işi planlar ve küçük
sonuçları toplar. Bizim için önemli dört kavram:

| Kavram | Ne | Neden önemli |
|---|---|---|
| Partition | Verinin paralel işlenen parçası | Parça sayısı paralelliği belirler. gzip dosyası tek parça: tek çekirdek. |
| Shuffle | Verinin anahtara göre worker'lar arasında yeniden dağıtılması (join, groupBy, sort) | En pahalı işlem: ağ + disk. Mümkünse kaçınılmalı. |
| Broadcast | Küçük bir veriyi her worker'a **bir kez** göndermek | Büyük tabloyu küçük tabloyla join yaparken shuffle'ı ortadan kaldırır. |
| Cache | Tekrar kullanılan veriyi bellekte tutmak | Aynı veriyi tekrar tekrar diskten okumayı önler. |

Projedeki hızlanmaların çoğu bu dört kavramdan geliyor: **shuffle'ı kaldırmak** ve **gereksiz hesabı yapmamak.**

### 3.2 Parquet: sütun bazlı ve bölünmüş veri

- **Sütun bazlı:** bir sorgu sadece ihtiyacı olan sütunları okur (iki sütunlu bir group-by, 8 sütunun hepsini okumaz).
- **Bölünebilir ve sıkıştırılmış:** 85 task paralel okur; snappy ile 11,5 GB → 5,7 GB.
- **Tipli:** tarih ve sayılar hazır; JSON'daki gibi her satırı metinden ayrıştırmak gerekmez.
- **Yıl bazında bölümleme:** "1 Eylül'den önceki satırlar" gibi bir filtre, gerekmeyen yılların klasörlerini hiç
  açmaz (partition pruning).

### 3.3 Implicit ALS (matris ayrıştırma)

![ALS](figures/fig_als.png)

- Kullanıcı × kitap matrisi 2 trilyon hücreli ama sadece %0,011'i dolu. ALS bu matrisi iki küçük matrisin çarpımına
  yaklaştırır: her kullanıcı için 32 sayılık bir vektör, her kitap için 32 sayılık bir vektör.
- **Tahmin:** skor(kullanıcı, kitap) = iki vektörün iç çarpımı. En yüksek skorlu, rafta olmayan 10 kitap öneridir.
- **Implicit:** dolu hücre "rafa ekledi" demek, güveni 1 + α (α = 10). Boş hücre zayıf bir "hayır" sayılır.
  Amaç fonksiyonu: Σ c_ui (p_ui − x_uᵀy_i)² + λ(‖x_u‖² + ‖y_i‖²) (Hu, Koren, Volinsky 2008).
- **Alternating least squares:** kitap vektörleri sabitken her kullanıcının vektörü kapalı formda (tek bir küçük
  doğrusal sistemle) bulunur, sonra tersi. Kullanıcılar birbirinden bağımsız çözüldüğü için Spark'ta bloklara bölünüp
  paralel çalışır.
- Ayarlarımız: rank 32, α = 10, λ = 0,1, 10 iterasyon, seed 42.
- **Ağırlıklı ALS (proposal'daki fikrimiz):** güven = 1 + w₁·okundu + w₂·(puan ≥ 4) + w₃·yorumlandı. Sızıntıyı önlemek
  için sinyal sadece `date_updated` kesimden önceyse sayıldı.

### 3.4 Top-10 skorlama: Spark'ın yöntemi ve bizim broadcast yöntemimiz

![Broadcast](figures/fig_broadcast.png)

**Spark'ın hazır yöntemi** (`recommendForUserSubset`) kullanıcı bloklarını kitap bloklarıyla **cross join** yapar,
bütün skorları **shuffle** eder ve her blokta **sıralar**. Rank 16'dan 64'e çıkınca (4 kat hesap) süre sadece %16
arttı: zaman hesaba değil, bu shuffle ve sıralamaya gidiyor.

**Bizim broadcast skorlamamız** (`src/topk.py`):
1. Kitap vektörleri (2,34 milyon × 32 sayı ≈ 300 MB) her worker'a **bir kez** gönderilir.
2. Her worker kendi kullanıcılarını numpy ile tek bir matris çarpımıyla skorlar.
3. En iyi 10'u `argpartition` ile bulur: tam sıralama yapmadan, doğrusal zamanda.
4. Raftaki kitaplar worker içinde çıkarılır.

Shuffle yok, sıralama yok, sonuç Spark'ınkiyle birebir aynı (Gonca'nın denetimi: 100 kullanıcıda sıralı listeler
aynı).

### 3.5 Popüler adaylar

Aynı broadcast yöntemi, ama sadece kesimden önceki 62 günde en çok eklenen **20.000 kitap** üzerinde (kataloğun
%0,85'i). İş 117 kat azalır. ALS'nin kendi ilk 10'unun %98,5'i zaten bu kitaplarda, bu yüzden Recall/MAP
değişmiyor. Ama listeler %1,5 farklı olabiliyor: kesin değil.

### 3.6 Sınırlı (bounded) skorlama: hızlı ve kesin

![Sınırlı skorlama](figures/fig_bounded.png)

Soru şuydu: "Sadece popüler 20 bin kitabı skorlamak kabul edilebilir mi? Nadir ama kullanıcıya çok uygun bir
kitabı kaçırmaz mıyız?" Çözüm: nadir kitaplara **sadece gerektiğinde** bakmak.

1. Kullanıcı önce popüler 20.000 kitapla skorlanır. s₁₀ = kullanıcının 10. en iyi skoru.
2. **Cauchy–Schwarz eşitsizliği:** iki vektörün iç çarpımı, uzunluklarının çarpımını geçemez: u·v ≤ ‖u‖·‖v‖.
   Yani uzunluğu ‖v‖ ≤ s₁₀ / ‖u‖ olan bir kitap, ne olursa olsun s₁₀'u geçemez ve ilk 10'a giremez.
3. Nadir kitaplar uzunluklarına göre bir kez sıralanır. Her kullanıcı için sadece sınırı aşan baştaki kısım
   skorlanır.

Sonuç **matematiksel olarak kesin** ilk 10 (kaba kuvvetle test edildi). Kullanıcı başına ortalama sadece 1.384 nadir
kitap skorlanıyor: 2,32 milyonun %0,06'sı.

### 3.7 LSH (denendi, kullanılmadı)

Locality-Sensitive Hashing, benzer vektörleri aynı kovaya koyarak yaklaşık en yakın kitapları bulur (ALS
vektörleri önce Euclidean uzaya dönüştürülür, Bachrach 2014). Proposal'da skorlamayı bununla hızlandırmayı
planlamıştık. Kullanıcı başına kitapların ~%11'ini aday tutuyordu (tüm veride ~250 bin kitap) ve yaklaşık sonuç
veriyordu. Sınırlı skorlama hem kesin hem çok daha hızlı olduğu için LSH'ye gerek kalmadı.

### 3.8 Graf yöntemi: RP3β rastgele yürüyüşü

Veri zaten bir graf: kullanıcılar ve kitaplar düğüm, her rafa ekleme bir kenar. "Benim son okuduklarımı okuyan
insanlar başka neyi okudu?" sorusu, grafta üç adımlık bir yürüyüşle sorulur:

**okur → son okuduğu kitap → o kitabın diğer okurları → onların okuduğu kitap**

(Christoffel vd. 2015; Paudel vd. 2016.) Bölüm 7'de gerçek bir okurla adım adım gösteriliyor.

- **Başlangıç:** okurun son 50 kitabı. Yeni kitaplar daha ağır: ağırlık = (1/n)^α · 0,5^(r/15), r = kitabın kaç kitap
  önce eklendiği (yarı ömür 15 kitap).
- **Kitaptan kitaba benzerlik:** S[i, j] = Σ_v (1/okur(i))^α · (1/kitap(v))^α, sonra j'nin okur sayısının β kuvvetine
  bölünür. Toplam, hem i'yi hem j'yi son kitapları arasında bulunduran okurlar (v) üzerinden.
  - okur(i): i'yi son kitapları arasında bulunduran okur sayısı; kitap(v): v'nin son kitap sayısı.
  - **α = 0,35:** adım olasılıklarını yumuşatır. Çok kitabı olan okurların etkisi aşırı küçülmez.
  - **β = 0,5:** popülerlik cezası. Herkesin okuduğu kitap cezalandırılır; yoksa her öneri Harry Potter olurdu.
- **Skor:** skor(okur, j) = Σ_i ağırlık(i) · S[i, j]. Raftakiler çıkarılır, ilk 10 alınır.
- Her kitap için en güçlü 400 komşu tutulur (seyreklik), hedef katalog son 62 günün en popüler 30.000 kitabı.
- **Eğitim yok:** benzerlik doğrudan birlikte okunma sayımlarından gelir; tek bir seyrek matris çarpımı.

**Büyük veride nasıl çalışıyor:**

| Adım | Nerede | Büyüklük | Süre |
|---|---|---|---|
| Her okurun son 50 kitabı (window, `row_number`) | Spark, 224M satır | 870 bin okur, 34,7M kenar | 487 sn |
| S = (adım 2) × (adım 3), satır başına en iyi 400 | Driver, scipy seyrek çarpım, 64 satırlık bloklar | 1,57M × 30 bin, 157,6M değer (1,27 GB) | 216 sn |
| Skorlama + raf filtresi | Worker'lar, S broadcast | 291.641 okur | 367 sn |

Gonca'nın %10 pilotu tüm rafları driver'a topluyordu; bu 291 bin kullanıcıda belleğe sığmaz. Tüm veri sürümünde
skorlama ve filtre worker'lara taşındı (sınırlı ALS skorlamasıyla aynı tasarım) ve iki seçenek eklendi: yürüyüşün
her son kitaptan başlayabilmesi ve yenilik ağırlığı. Pilot ayarlarıyla sonuç pilotla birebir aynı.

### 3.9 İki listeyi birleştirmek: RRF

Weighted Reciprocal Rank Fusion: skor(kitap) = (1 − λ)/(60 + A'daki sırası) + λ/(60 + B'deki sırası). λ doğrulama
döneminde seçilir. ALS + popülerlik ve graf + seri kuralı birleşimlerinde kullandık.

### 3.10 Seri kuralı (kontrol amaçlı)

Model kullanmayan basit kural: okurun son 50 kitabındaki her seri için okunmamış ciltler (en son seri önce), boşluk
popülerlikle doldurulur. Grafın başarısının ne kadarının "serinin sonraki kitabı"ndan geldiğini ölçmek için yazıldı.
Veri setinin seri ID'leri ciltleri birbirine bağlamadığı için seriler (seri adı, ilk yazar) ile yeniden kuruldu.

### 3.11 Değerlendirme ve istatistik

- **Recall@10** = ilk 10'daki isabet / kullanıcının eklediği kitap sayısı: "eklediklerinin ne kadarını bulduk?"
- **MAP@10:** isabetlerin sırasını da ödüllendirir. AP@10 = Σ (isabet olan her r sırasında precision@r) /
  min(eklenen sayısı, 10); MAP bunun kullanıcılar üzerinden ortalaması.
- **Eşleştirilmiş testler:** iki yöntem aynı kullanıcılarda çalıştığı için her kullanıcı için fark alınır.
  %95 bootstrap aralığı (kullanıcılar 1.000 kez yeniden örneklenir) ve eşleştirilmiş t-testi.

---

## 4. Ne önermiştik, ne yaptık?

| Proposal'daki plan | Durum | Ne değişti, neden |
|---|---|---|
| gzip → Parquet, okuma ölçümü | ✅ | ~150 kat hızlı sorgu |
| Zaman ayrımı, Recall/MAP, popülerlik ve ALS baseline'ları | ✅ | Doğrulama dönemi ve eşleştirilmiş anlamlılık testleri eklendi |
| Genre alt kümesiyle prototip | 🔄 | Yerine iç içe kullanıcı örneklemleri (%10 ⊂ %25 ⊂ %50 ⊂ %100): her boyutta aynı kullanıcılar |
| **Ağırlıklı ALS (ana katkı)** | ✅ denendi, **işe yaramadı** | Üç ağırlık setinin hepsi düz ALS'den %4–9 kötü |
| Dataproc'ta ölçekleme | ✅ kısmen | 1 VM, 2/4/7 worker ölçüldü. Kredi bitince yeni hesap ön ödeme istedi; ağır koşular ücretsiz Kaggle'a (4 vCPU, 30 GB) taşındı |
| LSH ile hızlı skorlama | ❌ gerek kalmadı | Daha basit ve kesin yöntemler bulundu (3.4–3.6) |
| (planda yoktu) Graf yöntemi RP3β | ✅ en iyi model | Veri bir graf olduğu için denendi; %10 pilotu Gonca, tüm veriye ölçekleme sonra |
| (planda yoktu) Karışım, seri kontrolü, cold-start | ✅ | Zayıf noktaları anlamak ve sonuçları sınamak için |

**Sunumda:** "Proposal'daki soruyu cevapladık (ağırlıklar yardımcı olmuyor). Ölçerken asıl darboğazın skorlama
olduğunu bulduk ve çözdük. Sonra verinin graf yapısını kullanarak doğruluğu 3 katına çıkardık."

---

## 5. Değerlendirme düzeni

![Zaman ayrımı](figures/fig_split.png)

- **Zamana göre ayrım:** 1 Eylül 2017 öncesi eğitim, sonrası test. Rastgele ayrım geleceği eğitime sızdırırdı.
- **Test hedefleri:** kesimden sonra eklenen, kullanıcının rafında olmayan ve eğitimde görülmüş kitaplar. Raftaki
  kitaplar önerilmez (raf filtresi).
- **Kullanıcılar:** tüm veride 291.641 test kullanıcısı; %10 örneklemde 28.725. Örneklem kullanıcı ID'sinin
  hash'iyle seçilir, bu yüzden iç içe. Geçmişi olmayan 5.636 kullanıcı (cold-start) ayrı değerlendirildi.
- **Doğrulama:** ayarlar asla test setinde seçilmedi. 1 Temmuz öncesiyle eğitip Temmuz–Ağustos'u tahmin ettik;
  en iyi ayar dondurulup test setinde bir kez çalıştırıldı.
- **Sayılar neden küçük (0,01–0,03)?** 2,34 milyon kitaptan 10 seçiyoruz ve kullanıcılar iki ayda ortalama ~15 kitap
  ekliyor, yani 10 öneriyle en fazla 10'u bulunabilir. Önemli olan göreli fark: graf popülerliğin 3,3 katı kitabı
  buluyor.

---

## 6. Adım adım yaptıklarımız ve sonuçları

### 6.1 Parquet dönüşümü ve okuma hızı

| | gzip JSON | Parquet |
|---|---|---|
| Boyut | 11,49 GB | **5,68 GB** (satır kaybı yok) |
| Paralel okuyan task | 1 | 85 |
| İki sütunlu group-by | 260 sn | **1,72 sn** (5 koşu ort.) |
| Dönüşüm | 16,3 dk, bir kez | |

Not: ~150 kat bu sorgu için geçerli, genel bir çarpan değil.

### 6.2 Zaman ayrımı ve popülerlik

Popülerlik (son 62 günün en çok eklenenleri) güçlü çıktı ve herkesin geçmesi gereken çıta oldu.

### 6.3 Ağırlıklı ALS: proposal'ın fikri

Doğrulama dönemi, %10 örneklem:

| Ağırlıklar (okundu, puan, yorum) | Recall@10 | MAP@10 | MAP değişimi |
|---|---|---|---|
| **0, 0, 0 (düz ALS)** | **0,01006** | **0,00748** | – |
| 1, 1, 1 | 0,00955 | 0,00704 | −%5,9 |
| 1, 3, 3 | 0,00937 | 0,00684 | −%8,6 |
| 0, 2, 4 | 0,00975 | 0,00716 | −%4,3 |

Tahmin ettiğimiz şey bir sonraki rafa ekleme; bunların çoğu yeni "to-read" kitaplar. Okumak, puanlamak ve yorumlamak
farklı bir davranış; onlara ağırlık vermek modeli hedeften uzaklaştırıyor olabilir (bu açıklama test edilmedi).

### 6.4 ALS ayarı

Doğrulama döneminde rank 16/32/64 × α 1/5/10/40 denendi (MAP@10):

| Rank | α = 1 | α = 5 | α = 10 | α = 40 | Eğitim |
|---|---|---|---|---|---|
| 16 | 0,0070 | 0,0071 | 0,0070 | 0,0067 | 326 sn |
| 32 | 0,0077 | 0,0074 | 0,0075 | 0,0071 | 584 sn |
| 64 | **0,0080** | 0,0080 | 0,0079 | 0,0075 | 1.191 sn |

Popülerlik: 0,0081. **Rank önemli, α pek değil.** En iyi ALS bile popülerliği sadece yakalıyor; rank 64 testte de
popülerlikten anlamlı farklı değil (p = 0,74) ve eğitimi iki kat uzun. Rank 32, α 10 kaldı.

### 6.5 Cluster ölçeklemesi (Google Cloud Dataproc)

ALS rank 32, Spark'ın kendi skorlamasıyla, saniye:

| Kurulum | Örneklem | Eğitim | Skorlama |
|---|---|---|---|
| Laptop (10 çekirdek) | %10 | 63 | 525 |
| 1 bulut makinesi (4 vCPU) | %10 | 444 | 1.752 |
| Dataproc 2 / 4 / 7 worker | %10 | 243 / 159 / 105 | 1.170 / 471 / 308 |
| Laptop (18 GB, 20 block) | %100 | 612 | 8.781 |
| Dataproc 7 worker (28 çekirdek) | %100 | 466 | 5.084 |

- Cluster iki adımı da hızlandırıyor; ama block sayısı cluster boyutuyla değişti (8/16/28), saf bir worker etkisi değil.
- **Spark ayarları** (4 worker, her seferinde bir ayar): 32 shuffle partition az (~%15 yavaş); disk-only storage
  skorlamayı ~%10 yavaşlatıyor; 8 block'ta en yoğun executor 5 GiB heap'in 4,5 GB'ını kullanıyor, 32 block en az
  bellek.
- **En önemli gözlem:** her kurulumda sürenin çoğu skorlamaya gidiyor (tüm veride 612 sn eğitim, 8.781 sn skorlama).
  Bu bizi 6.6'ya götürdü.

### 6.6 Skorlama darboğazının çözümü

Yöntemler 3.4–3.6'da. Tüm veri, 291.641 kullanıcı:

![Skorlama süresi](figures/fig_scoring_time.png)

| Kurulum | Çekirdek | Toplam skorlama | Recall@10 | MAP@10 | Kesin ilk 10 ile aynı |
|---|---|---|---|---|---|
| Laptop, Spark | 10 | 8.781 sn | 0,0086 | 0,0058 | |
| Dataproc 7 worker, Spark | 28 | 5.084 sn | 0,0085 | 0,0058 | |
| Broadcast, kesin (4 koşu ort.) | 4 | 3.827 sn | 0,0085 | 0,0058 | %100 |
| Popüler 20k (4 koşu ort.) | 4 | 448 sn | 0,0085 | 0,0058 | %98,5 |
| **Sınırlı, kesin** | 4 | **234 sn** | 0,0085 | 0,0058 | **%100** |

- Sınırlı skorlama 28 çekirdekli cluster'dan **22 kat**, kesin broadcast'ten 18 kat hızlı.
- "Toplam" süreye raf filtresi ve değerlendirme dahil; Spark ölçümleri de böyle (adil karşılaştırma).
- **Artık darboğaz eğitim:** Kaggle'da ALS eğitimi ortalama 48 dk; cluster'da 7 worker ile 8 dk. Eğitim cluster'da
  iyi ölçekleniyor, skorlama artık sorun değil.

![Kapsama](figures/fig_coverage.png)

Popüler adaylar neden kayıpsız: ALS'nin önerilerinin %98,5'i zaten son çoksatanlar. Ama kullanıcıların eklediği
kitapların sadece %48'i bu listede: uzun kuyruğu ALS bulamıyor. Bu, graf yöntemine geçme nedenlerinden biri.

### 6.7 Ölçekleme davranışı

![Veri boyutu](figures/fig_data_curve.png)

- **Popüler adaylar veriyle doğrusal büyüyor** (iş = kullanıcı × 20.000). Kesin broadcast daha hızlı büyüyor çünkü
  katalog da büyüyor (%10'da 1,39M kitap, %100'de 2,34M). Doğruluk her boyutta aynı.

![Çekirdekler](figures/fig_cores.png)

- 1 → 2 çekirdek 1,4–1,9 kat hızlandırıyor, 2 → 4 vCPU hızlandırmıyor (Kaggle'ın 4 vCPU'su büyük olasılıkla
  2 fiziksel çekirdek). **Hızlanma çekirdekten değil, işi azaltmaktan geliyor.**
- Kaggle oturumlarının hızı değişiyor (aynı iş 1,9 kata kadar yavaş). Aynı oturumdaki oranlar sabit; bu yüzden
  hızlanmaları aynı oturum içinde veriyoruz. Recall/MAP her koşuda aynı.

### 6.8 ALS mi popülerlik mi?

| Tüm veri, eşleştirilmiş test | ALS | Popülerlik | Fark | p |
|---|---|---|---|---|
| Recall@10 | 0,00851 | 0,00938 | −%9,3 | 8e−10 |
| MAP@10 | 0,00577 | 0,00537 | +%7,5 | 1e−5 |

Popülerlik daha çok kitap buluyor, ALS isabetlerini daha üste koyuyor. %10 örneklemde MAP farkı anlamlı değil:
**iki yöntemi ayırmak için tüm veri gerekiyor**; tüm veride koşmayı ucuzlatmanın bir faydası daha.

### 6.9 ALS + popülerlik karışımı

RRF ile (λ = 0,6, doğrulamada seçildi): Recall 0,01131, MAP 0,00736. Popülerlikten %21 / %37, ALS'den %33 / %28
iyi, p < 1e−60. Ek maliyet 94 sn. İki yöntem farklı yerlerde yanılıyor: popülerlik "şu an trend olanı", ALS
"kullanıcının zevkini" getiriyor.

### 6.10 Graf yöntemi: ayar ve sonuçlar

![Graf ayarı](figures/fig_graph_tuning.png)

- **Tur 1** (pilot 0,0124 → 0,0173, +%40): en büyük kazanç **sadece son 50 kitabı kullanmak**. Birinin son
  haftalarda okudukları, tüm rafından çok daha iyi tahmin ediyor.
- **Tur 2** (→ 0,0210, +%21): α 0,35, β 0,5, yarı ömür 15 kitap, 400 komşu, 30 bin katalog.
- Tur 2 tüm veride daha az kazandırdı (+%2,6 Recall, +%6,2 MAP). Örneklemde ayarlanan değerler tüm veriye kısmen
  taşınıyor; adım başı kazanç %1–4'e düşünce ayar durdu.

![Doğruluk](figures/fig_accuracy.png)

| Tüm veri | Recall@10 | MAP@10 | Farklı kitap (çeşitlilik) |
|---|---|---|---|
| Popülerlik | 0,00938 | 0,00537 | 71 |
| ALS | 0,00851 | 0,00577 | 9.040 |
| ALS + popülerlik | 0,01131 | 0,00736 | |
| **Graf (final)** | **0,03056** | **0,02100** | **26.914** |

- Recall popülerliğin 3,3 katı, MAP ALS'nin 3,6 katı. Eşleştirilmiş testlerin hepsinde p ≈ 0 (t = 81–103).
- **Graf + ALS birleşimi yardımcı olmuyor:** doğrulama "sadece graf"ı seçti.
- **Çeşitlilik:** 26.914 farklı kitap; ALS'nin 3, popülerliğin 380 katı.

| Hız, tüm veri | Graf (final) | ALS |
|---|---|---|
| Son kitaplar + raflar (Spark) | 487 sn | |
| Model: graf kurulumu / ALS eğitimi | 216 sn | 1.972–2.942 sn |
| Skorlama + raf filtresi | 367 sn | 234 sn (sınırlı) |
| **Toplam** | **1.094 sn** | **≈ 2.200–3.200 sn** |
| En yüksek RAM | 16,9 GB | |

![Hız ve doğruluk](figures/fig_speed_accuracy.png)

### 6.11 Sadece "serinin sonraki kitabı" mı?

Test kitaplarının %11'i kullanıcının başladığı bir serinin devamı; kullanıcıların %39'unda en az bir tane var.

| Tüm veri | Recall@10 | MAP@10 | İsabetlerde seri kitabı payı |
|---|---|---|---|
| Popülerlik | 0,00938 | 0,00537 | %5,7 |
| Seri kuralı (model yok) | 0,01965 | 0,01654 | %97 |
| Graf, seri kitapları çıkarılmış | 0,02094 | 0,01321 | %0 |
| Graf (final) | 0,03056 | 0,02100 | %36,6 |
| **Graf + seri kuralı** | **0,03132** | **0,02197** | |

- **Seriler sinyalin büyük parçası:** modelsiz seri kuralı popülerliği, ALS'yi ve karışımı geçiyor.
- **Ama graf sadece seri değil:** tüm seri kitapları çıkarılınca bile popülerliğin +%123 / +%146 üstünde ve
  isabetlerinin %78'ini koruyor. Seri kuralını da geçiyor (+%56 / +%27).
- Graf + seri kuralı küçük ama anlamlı bir kazanç veriyor (+%2,5 / +%4,6, p < 1e−14).

### 6.12 Cold-start kullanıcılar

Geçmişi olmayan 5.636 kullanıcıya popülerlik: Recall 0,0215, MAP 0,0259. MAP, geçmişi olanlardakinin ~5 katı: yeni
kullanıcılar trendleri takip ediyor.

---

## 7. Örnek: model bir okur için nasıl karar veriyor?

Final graf ayarı tüm veride yeniden kuruldu (Kaggle, `src/16_explain.py`; matris final modelle birebir aynı:
157.561.745 değer). Sonra gerçek test kullanıcıları skorlandı ve her öneri için hangi son kitabın skora ne kadar katkı
yaptığı ve kaç okurun bu bağlantıyı kurduğu hesaplandı. Sunum için kitapları tanıdık bir okur seçtik.

![Grafın yürüyüşü](figures/fig_example_walk.png)

**Okur:** 1 Eylül 2017'den önce rafında 71 kitap var. Son eklediği kitaplar arasında *Harry Potter and the Order of
the Phoenix* (5. kitap) ve biraz daha önce *The Fault in Our Stars* var. Test döneminde (Eylül–Kasım) 35 kitap ekledi.

**Grafın akıl yürütmesi, adım adım:**
1. **Harry Potter 5 → Harry Potter 6.** *Order of the Phoenix*'i son 50 kitabı arasında bulunduran 40.378 okurdan
   32.559'u (%81) *Half-Blood Prince*'i de bulunduruyor. Bu, skorun %73'ünü veriyor ve kitap 1. sıraya çıkıyor.
   Okur gerçekten ekledi. (Seri devamı: beklenen ama doğru.)
2. **The Fault in Our Stars → The Book Thief.** 53.950 okurdan 9.525'i ikisini de bulunduruyor. Seri ilişkisi yok,
   aynı yazar değil: bağlantıyı sadece birlikte okuma kuruyor. 7. sıra, okur ekledi.
3. **The Fault in Our Stars → The Perks of Being a Wallflower.** 10.388 ortak okur. 9. sıra, okur ekledi.
4. **Neden çoksatanlar listeyi doldurmuyor?** Her kitabın skoru, okur sayısının β (0,5) kuvvetine bölünüyor. Listede
   *The Hunger Games* (69.742 okur) gibi popüler kitaplar da var, ama liste genel çoksatanlarla değil, bu okurun son
   kitaplarına yakın kitaplarla dolu (popülerliğin listesiyle karşılaştırın).

![Graf ve popülerlik listesi](figures/fig_example_list.png)

**Karşılaştırma:** Grafın 10 önerisinden 3'ünü, popülerliğin listesinden 2'sini (*The Handmaid's Tale*, *1984*)
ekledi. Popülerliğin listesi herkese aynı; grafın listesi bu okurun son kitaplarını takip ediyor (Harry Potter'ın
devamı, gençlik romanları). İki yöntemin farklı kitapları bulması, karışımların neden işe yaradığını da gösteriyor.

**Sunumda nasıl anlatılır:** "Bu okur yakın zamanda Harry Potter 5 ve The Fault in Our Stars okumuş. Harry Potter 5
okuyanların %81'i 6. kitabı da okumuş; The Fault in Our Stars okuyanların 10 bini The Perks of Being a Wallflower'ı
okumuş. Graf bu çizgileri çekiyor ve okur bu üç kitabı da gerçekten ekliyor. Model hiçbir tür, yazar veya seri
bilgisi kullanmıyor; sadece kimin neyi birlikte okuduğunu."

**Başka örnekler** (aynı koşu, `results/explain_interactions_p100_selected_named.md`):
- *Truly Madly Guilty* okuyan bir okura graf 1. sırada *Big Little Lies*'ı önerdi (2.805 ortak okur; aynı yazar,
  Liane Moriarty, ama model yazarı bilmiyor). Okur grafın ilk 10'undan 4 kitap ekledi; popülerlikten hiç.
- *Red Rising* (1. kitap) okuyan bir okura graf 1. sırada *Golden Son* (2), 5. sırada *Morning Star* (3) önerdi;
  ikisi de eklendi.

---

## 8. Final sonuçlar

| Yöntem (tüm veri, 291.641 kullanıcı) | Recall@10 | MAP@10 | Popülerliğe göre |
|---|---|---|---|
| Popülerlik | 0,00938 | 0,00537 | – |
| Implicit ALS | 0,00851 | 0,00577 | −%9 / +%7 |
| ALS + popülerlik | 0,01131 | 0,00736 | +%21 / +%37 |
| **Graf RP3β** | **0,03056** | **0,02100** | **+%226 / +%291** |
| Graf + seri kuralı | 0,03132 | 0,02197 | +%234 / +%309 |

| İş (tüm veri) | Önce | Sonra | Kazanç |
|---|---|---|---|
| Okuma (group-by) | 260 sn (gzip) | 1,72 sn (Parquet) | ~150× |
| Tüm kullanıcılara ALS önerisi | 5.084 sn (28 çekirdek cluster) | 234 sn (4 vCPU, kesin) | 22× |
| En iyi model uçtan uca | – | 1.094 sn (graf, 4 vCPU) | ALS'den ~3× hızlı |

**Tek cümlede:** En iyi modelimiz hem en doğru hem en hızlı olanı. Büyük veri kazancı "daha çok makine"den değil,
**daha az ve doğru iş yapmaktan** geldi: sütun bazlı format, broadcast + yerel hesap (shuffle yok), matematiksel
sınırla budama ve seyrek graf.

---

## 9. Karşılaştığımız zorluklar ve çözümler

| Zorluk | Çözüm |
|---|---|
| gzip bölünemiyor: 11,5 GB tek task ile okunuyor | Bir kez Parquet'e çevirme, yıl bazında bölümleme |
| Skorlama sürenin %90'ı (Spark'ın cross join + shuffle + sort'u) | Broadcast + numpy + argpartition; popüler adaylar; Cauchy–Schwarz sınırı |
| "Sadece 20 bin kitap" adil mi? | Sınırlı skorlama: kesin ve daha hızlı |
| Google Cloud kredisi bitti, yeni hesap ön ödeme istedi | Ücretsiz Kaggle CPU defterleri (internetsiz: PySpark ayrı bir dataset'ten kuruldu) |
| Kaggle hızı oturumdan oturuma değişiyor (1,9 kata kadar) | Aynı oturumdaki oranlar, 3–4 tekrar, CPU modeli kaydı, ağır koşular tek başına |
| LSH çok yavaş ve yaklaşık | Daha basit ve kesin yöntemler |
| Graf pilotu tüm rafları driver'a topluyordu | Skorlama ve raf filtresi worker'larda, matris broadcast |
| Seri ID'leri ciltleri bağlamıyor (Harry Potter 1 ve 2 farklı ID) | (seri adı, ilk yazar) ile yeni seri haritası |
| Test sızıntısı riski | Doğrulama dönemi; sinyal sadece `date_updated` kesimden önceyse |

---

## 10. Bulgularımız

1. **Darboğaz beklediğin yerde olmayabilir: ölç.** Eğitimi dağıtmaya odaklanmıştık; asıl süre öneri üretimindeydi.
2. **Doğru algoritma donanımı yener.** Tek 4-vCPU makine, kesin sonuçla 28 çekirdekli cluster'dan 22 kat hızlı.
   Çekirdeği 2'den 4'e çıkarmak bir şey kazandırmadı; işi 100 kat azaltmak kazandırdı.
3. **Okuma, puan ve yorum sinyalleri rafa eklemeyi tahmine yardım etmiyor.** Hedef davranış (keşif, "to-read") ile
   sinyal (okumak, değerlendirmek) farklı.
4. **ALS popülerliği zor geçiyor:** önerilerinin %98,5'i son çoksatanlar, uzun kuyruğa ulaşamıyor.
5. **Graf yapısını kullanmak doğruluğu 3 katına çıkardı;** eğitimsiz ve daha hızlı. En büyük etken: okurun **son**
   kitapları.
6. **Kazancın bir kısmı seri devamından geliyor ama hepsi değil:** seri kitapları olmadan da graf popülerliğin
   2 katından fazla.
7. **Örneklemde ayar tüm veriye kısmen taşınıyor;** bazı farklar sadece tüm veride anlamlı çıktı. Tüm veride
   çalışmak önemli.

---

## 11. Sınırlar (dürüstçe söylenecekler)

- **Yeni yöntemler gerçek bir cluster'da ölçülemedi** (Google Cloud ön ödeme istedi). Cluster sayıları kredi
  bitmeden önceki Spark skorlamasına ait; hızlanmalar tek makinede ölçüldü.
- **Graf matrisi driver'da kuruluyor.** 1,27 GB için sorun değil; çok daha büyük veride Spark'ta blok blok seyrek
  çarpım gerekir.
- **Kaggle'ın CPU'su değişken;** mutlak süreler oynayabiliyor, oranlar sağlam.
- **Ayarlar %10 örneklemde yapıldı;** tüm veride daha az kazandırdı.
- **Sadece üç ağırlık seti denendi;** ama eğilim tutarlı (hepsi kötü).

---

## 12. Olası sorular ve cevaplar

**Veri ve değerlendirme**
- *Neden zamana göre ayırdınız?* Gerçek kullanım geçmişten geleceği tahmin etmek. Rastgele ayrım gelecekteki eklemeleri
  eğitime sızdırır.
- *Neden 1 Eylül?* Veri 5 Kasım 2017'de bitiyor: iki aylık test, 4,99 milyon ekleme, Ocak zirvesi yok.
- *MAP ile Recall farkı?* Recall kaç tanesini bulduğunu, MAP bunları kaçıncı sıraya koyduğunu da ölçer.
- *Sayılar neden bu kadar küçük?* 2,34 milyon kitaptan 10 seçiyoruz. Önemli olan göreli fark ve anlamlılık.
- *Test verisine bakarak ayar yaptınız mı?* Hayır; her ayar Temmuz–Ağustos doğrulama döneminde seçildi.
- *Farklar anlamlı mı?* 291.641 kullanıcıda eşleştirilmiş bootstrap ve t-testi; graf için t = 81–103.

**Büyük veri ve Spark**
- *Parquet neden bu kadar hızlı?* Sütun bazlı, sıkıştırılmış, bölünebilir ve tipli; yıl bölümlemesiyle gereksiz
  klasörler hiç okunmuyor.
- *Spark'ın yöntemi neden yavaş?* Kullanıcı ve kitap bloklarını cross join yapıp bütün skorları shuffle ediyor ve
  sıralıyor. Rank 4 katına çıkınca süre sadece %16 arttı: zaman hesapta değil, veri taşımada.
- *Broadcast neden hızlı?* 300 MB'lık kitap matrisi her worker'a bir kez gidiyor; sonra her şey yerel: ağ trafiği
  ve sıralama yok.
- *Sınırlı skorlama neden kesin?* Cauchy–Schwarz: u·v ≤ ‖u‖‖v‖. Üst sınırı 10. skordan küçük olan kitap ilk 10'a
  giremez, skorlamaya gerek yok.
- *Cluster kullanmadınız mı?* Kullandık: Dataproc'ta 2/4/7 worker ölçüldü. Krediden sonra yeni yöntemleri tek
  makinede ölçtük ve tek makinenin cluster'ı nasıl geçtiğini gösterdik. Eğitim gibi ölçeklenen adımlar için cluster
  hâlâ faydalı (8 dk ve 48 dk).
- *4 çekirdek neden 2'den hızlı değil?* Büyük olasılıkla 4 vCPU = 2 fiziksel çekirdek + hyper-threading.
- *Süreler güvenilir mi?* Aynı oturumda tekrarların sapması %1–8; bu yüzden hızlanmaları aynı oturum içinde veriyoruz.
- *LSH neden kullanılmadı?* Çok aday tutuyordu ve yaklaşık sonuç veriyordu; sınırlı skorlama kesin ve daha hızlı.

**Modeller**
- *Implicit ALS nedir?* Kullanıcı ve kitaplara 32 boyutlu vektörler öğrenen matris ayrıştırma; eklenmeyen kitabı
  düşük güvenli "hayır" sayar; alternating least squares ile Spark'ta paralel çözülür.
- *RP3β'yı bir cümlede anlat.* "Senin son okuduklarını okuyan insanların okuduğu, ama herkesin okumadığı kitaplar."
- *α ve β ne yapıyor?* α adım olasılıklarını yumuşatır; β popüler kitapları cezalandırır.
- *Neden eğitim yok?* Benzerlik doğrudan birlikte okunma sayımlarından gelir: tek bir seyrek matris çarpımı.
- *Graf neden ALS'den iyi?* ALS her kullanıcıyı 32 sayıyla özetliyor; bu ortalama bir zevk ve çoksatanlara kayıyor.
  Graf okurun son kitaplarına doğrudan bakıyor ve somut birlikte okunma ilişkilerini kullanıyor.
- *Sadece seri devamı mı buluyor?* Hayır: seri kitapları çıkarılınca bile popülerliğin 2,2 katı Recall.
- *Graf ile ALS'yi birleştirdiniz mi?* Evet; doğrulama "sadece graf"ı seçti.

---

## 13. 12 dakikalık sunum için önerilen akış

| Dakika | Konu | Ana mesaj | Grafik |
|---|---|---|---|
| 0–1 | Problem | 228M ekleme, bir sonraki kitap; neden büyük veri | `fig_bigdata` |
| 1–2 | Veri | Parquet yapısı, long tail, okunma oranı düşüyor | Parquet tablosu, `fig_long_tail` |
| 2–3 | Değerlendirme | Zaman ayrımı, doğrulama, Recall/MAP | `fig_split` |
| 3–4 | Proposal | Ağırlıklı ALS: önerdik, ölçtük, işe yaramadı | `fig_als`, ağırlık tablosu |
| 4–7 | Skorlama darboğazı | %90 skorlama → broadcast → popüler adaylar → sınırlı skorlama | `fig_broadcast`, `fig_bounded`, `fig_scoring_time` |
| 7–8 | Ölçekleme | Veri boyutu, çekirdekler, cluster | `fig_data_curve`, `fig_cores` |
| 8–10,5 | Graf RP3β | Fikir, gerçek bir okur, sonuç | Örnek figürü, `fig_accuracy` |
| 10,5–11,5 | Kontrol ve karşılaştırma | Sadece seri değil; hem hızlı hem doğru | `fig_speed_accuracy` |
| 11,5–12 | Bulgular | 3 cümle | `fig_bigdata` |

Her üyenin bir bölümü anlatması iyi olur; soru-cevapta o bölümün sahibi cevaplar.

---

## 14. Sözlük

| Terim | Anlamı |
|---|---|
| Implicit feedback | Açık puan yerine davranış (rafa ekleme) |
| ALS | Alternating Least Squares: kullanıcı ve kitap vektörlerini sırayla çözen matris ayrıştırma |
| Rank | ALS vektörlerinin boyutu (32) |
| Partition / shuffle / broadcast | Bkz. 3.1 |
| Top-K, argpartition | En büyük K değeri tam sıralama yapmadan bulmak |
| Cauchy–Schwarz | u·v ≤ ‖u‖‖v‖ |
| RP3β | Popülerlik cezalı 3 adımlı rastgele yürüyüş |
| RRF | İki sıralamayı 1/(60 + sıra) ile birleştirme |
| Paired bootstrap | Aynı kullanıcılardaki farkları yeniden örnekleyerek güven aralığı |
| Cold-start | Hiç geçmişi olmayan kullanıcı |
| Long tail | Az sayıda popüler, çok sayıda nadir öğe |

---

## 15. Kim ne yaptı

| | Ana katkılar |
|---|---|
| **Sude** | Spark ve Google Cloud kurulumu, ilk cluster deneyleri, veri indirme, Parquet dönüşümü, Dataproc ölçekleme koşuları |
| **Büşra** | Zaman ayrımı, değerlendirme kodu, ALS modelleri ve ayarı; Kaggle düzeni, hızlı skorlama (broadcast, popüler, sınırlı), ölçek eğrisi, çekirdek testi, anlamlılık testleri, karışım, grafın tüm veriye ölçeklenmesi ve ayarı, seri kontrolü, örnekler |
| **Gonca** | Keşifsel analiz ve grafikler, okuma benchmark'ı, Spark ayar karşılaştırması; graf yöntemi RP3β pilotu (%10, doğrulama + test), Spark/broadcast doğruluk denetimi, birim testleri |

---

## 16. Dosya haritası

| Ne | Nerede |
|---|---|
| Tüm sonuç tabloları | `results/RESULTS_KAGGLE.md` |
| Ham ölçümler | `results/metrics.jsonl`, `metrics_kaggle.jsonl`, `metrics_colab.jsonl` |
| Parquet + split | `src/01_convert_to_parquet.py`, `src/04_split_and_popularity.py`, `src/evaluation.py` |
| ALS + ayar | `src/05_als.py`, `src/06_tune_als.py` |
| Hızlı skorlama | `src/topk.py`, `src/10_fast_scoring.py` |
| Anlamlılık, kapsama, karışım | `src/11_analysis.py`, `src/analysis_statistics.py` |
| Graf | `src/graph.py`, `src/14_graph.py` (pilot: `src/13_graph_rp3b.py`, `src/rp3b_core.py`) |
| Seri kontrolü | `src/series_map.py`, `src/15_series.py` |
| Örnek açıklama | `src/16_explain.py`, `report/explain_figures.py` |
| Kaggle koşuları | `kaggle/run_kaggle.py`, `kaggle/push.sh` |
| Grafikler ve PDF | `report/presentation_figures.py`, `report/build_pdfs.sh` |
