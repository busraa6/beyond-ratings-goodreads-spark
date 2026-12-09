"""Builds PNG/PDF figures and a readable EDA.md from the CSVs written by 03_eda.py (no Spark needed).

Usage: python src/03b_eda_report.py [--name interactions]
"""
import argparse
import json

import pandas as pd

from common import RESULTS
from eda_figures import all_eda

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
args = ap.parse_args()
d = RESULTS / f"eda_{args.name}"

overall = pd.read_csv(d / "overall.csv").iloc[0]
per_month = pd.read_csv(d / "per_month.csv")
per_month["month"] = pd.to_datetime(per_month["month"])
per_year = pd.read_csv(d / "per_year.csv")
ratings = pd.read_csv(d / "ratings.csv")
tails = json.loads((d / "long_tail.json").read_text())
CUTOFF = pd.Timestamp("2017-09-01")


# Figures: drawn by eda_figures.py (same style as the report figure).
all_eda(d)

valid = per_year[(per_year["year"] >= 2007) & (per_year["year"] <= 2017)]
odd = per_year[(per_year["year"] < 2007) | (per_year["year"] > 2017) | per_year["year"].isna()]
test_months = per_month[per_month["month"] >= CUTOFF]
pct = lambda x: f"{100 * x:.1f}%"

md = f"""# EDA: Goodreads interactions ({args.name})

## Genel bakış
| | |
|---|---|
| Etkileşim (rafa ekleme) | {int(overall.n):,} |
| Kullanıcı | {int(overall.users):,} |
| Kitap | {int(overall.books):,} |
| Okunmuş (is_read) | {pct(overall.read_rate)} |
| Puanlanmış (rating > 0) | {pct(overall.rated_rate)} |
| Review yazılmış | {pct(overall.review_rate)} |
| Ortalama puan (puanlanmışlarda) | {overall.avg_rating:.2f} |
| Son ekleme | {overall.last_added} |

## Zaman (Şekil 1)
![](fig1_adds_per_month.png)

- 2007–2017 arası satırlar: {int(valid.n.sum()):,} ({pct(valid.n.sum() / overall.n)}).
  Bu aralığın dışında kalan satırlar: **{int(odd.n.sum()):,}**. Çoğu 2001–2006 arası; {int(odd[odd.year < 1990].n.sum()):,} tanesi
  açıkça geçersiz yıllarda (ör. 101, 1012). Hepsi veride tutuldu.
- Test dönemi (1 Eylül 2017 sonrası): {int(test_months.adds.sum()):,} ekleme.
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
| Medyan etkileşim | {tails['user_id']['median']} | {tails['book_id']['median']} |
| %90'lık dilim | {tails['user_id']['p90']} | {tails['book_id']['p90']} |
| %99'luk dilim | {tails['user_id']['p99']} | {tails['book_id']['p99']} |
| En fazla | {tails['user_id']['max']:,} | {tails['book_id']['max']:,} |
| En aktif %1'in payı | {pct(tails['user_id']['top1pct_share'])} | {pct(tails['book_id']['top1pct_share'])} |
| En aktif %10'un payı | {pct(tails['user_id']['top10pct_share'])} | {pct(tails['book_id']['top10pct_share'])} |

Kitapların en popüler %1'i tüm etkileşimlerin yarısından fazlasını alıyor. Bu dağılım ALS'de bazı blokların çok
büyük olmasına (veri dengesizliği / skew) yol açıyor; proposal'daki "block sayısı ve partition ayarı" motivasyonu bu.

## Puanlar (Şekil 3)
![](fig3_ratings.png)

Etkileşimlerin {pct(ratings.loc[ratings.rating == 0, 'n'].iloc[0] / overall.n)}'ü puansız (rating = 0).
Bu yüzden açık puan (explicit) yerine implicit ALS kullanıyoruz; puan sadece güven ağırlığına sinyal olarak giriyor.
"""
(d / "EDA.md").write_text(md)
print(d / "EDA.md")
