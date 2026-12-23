# EDA: Goodreads interactions (interactions)

## Genel bakış
| | |
|---|---|
| Etkileşim (rafa ekleme) | 228,648,342 |
| Kullanıcı | 876,145 |
| Kitap | 2,360,650 |
| Okunmuş (is_read) | 49.0% |
| Puanlanmış (rating > 0) | 45.7% |
| Review yazılmış | 7.1% |
| Ortalama puan (puanlanmışlarda) | 3.94 |
| Son ekleme | 2017-11-05 18:55:45 |

## Zaman (Şekil 1)
![](fig1_adds_per_month.png)

- 2007–2017 arası satırlar: 228,638,604 (100.0%).
  Bu aralığın dışında kalan satırlar: **9,738**. Çoğu 2001–2006 arası; 103 tanesi
  açıkça geçersiz yıllarda (ör. 101, 1012). Hepsi veride tutuldu.
- Test dönemi (1 Eylül 2017 sonrası): 4,990,737 ekleme.
  Kasım 2017 kısmi bir ay (veri 5 Kasım'da bitiyor).
- 2012'den sonra hacim ayda ~3M eklemede sabitleniyor. 2013'ten beri her yılın en yoğun ayı Ocak (yeni yıl okuma
  hedefleri; Şekil 4). Test dönemi (Eylül–Ekim) bir Ocak zirvesi içermiyor, yani "normal" aylardan oluşuyor.
- Son ay (Kasım 2017) yarım olduğu için grafiklerde gösterilmiyor.
- Okunma oranı son aylarda düşüyor: yeni eklenen kitaplar çoğunlukla "to-read" rafında ve henüz okunmamış.
  Bu, ağırlıklı ALS'deki "is_read" sinyalinin yeni eklemelerde zayıf olacağı anlamına geliyor.

## Mevsimsellik (Şekil 4)
![](fig4_season.png)

Her hücre bir ayın ekleme sayısı (milyon). Ocak sütunu 2013'ten itibaren her yıl en koyu hücre.

## Long-tail (Şekil 2)
![](fig2_long_tail.png)

Grafik, en aktif kitapların / kullanıcıların (soldan sağa, log ölçek) tüm etkileşimlerin ne kadarını aldığını gösteriyor.

| | Kullanıcı | Kitap |
|---|---|---|
| Medyan etkileşim | 100 | 9 |
| %90'lık dilim | 601 | 120 |
| %99'luk dilim | 2364 | 1274 |
| En fazla | 119,777 | 314,685 |
| En aktif %1'in payı | 18.2% | 52.7% |
| En aktif %10'un payı | 54.1% | 83.4% |

Kitapların en popüler %1'i tüm etkileşimlerin yarısından fazlasını alıyor. Bu dağılım ALS'de bazı blokların çok
büyük olmasına (veri dengesizliği / skew) yol açıyor; proposal'daki "block sayısı ve partition ayarı" motivasyonu bu.

## Puanlar (Şekil 3)
![](fig3_ratings.png)

Etkileşimlerin 54.3%'ü puansız (rating = 0).
Bu yüzden açık puan (explicit) yerine implicit ALS kullanıyoruz; puan sadece güven ağırlığına sinyal olarak giriyor.
