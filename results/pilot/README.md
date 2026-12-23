# Deney kayıtları

Bu sayfa yapılan çalışmanın izini bir arada gösterir. Kaggle notebook'ları kullanıcı tarafından çalıştırıldı; kod/deney hazırlama, sentetik test ve sonuç incelemesine OpenAI Codex yardımcı oldu. Büşra'nın devralınan sonuçları ayrı kaynak olarak tutuldu. Yeni veri koşusu yapılmadan kayıtlardan daha geniş kapsamda sonuç çıkarılmadı.

> **Güncelleme (16 Aralık):** Bu sayfa pilot dönemindeki kayıttır. O zaman açık olan işler (tüm veri, graph–ALS
> eşleştirilmiş testi) sonra yapıldı: [results/README.md](../README.md), "Graph method".

## Koşu dizini

| Deney | Veri / değerlendirme | Durum ve kanıt |
|---|---|---|
| Önceki proje deneyleri | Okuma, EDA, ALS, laptop/cluster | `results/metrics.jsonl`: 124 eski kayıt; progress report |
| Büşra'nın Kaggle deneyleri | Validation grid'i; %10 ve tam veri hızlı scoring | `results/metrics_kaggle.jsonl`: 31 kayıt; `results/README.md` |
| Aynı modelde doğrulama | p10 model, 100 test kullanıcısı, rank 32 / alpha 10 | Tamamlandı; `results/pilot/verification/2026-12-14/` |
| Graph küçük validation pilotu | p10, 2.000 kitap, 1.000 validation kullanıcısı, 6 ayar | Tamamlandı; `results/pilot/graph/2026-12-14-p10-c2000/` |
| Graph geniş validation | p10, 20.000 kitap, 30.029 validation kullanıcısı, 6 ayar | Tamamlandı; `results/pilot/graph/2026-12-15-p10-c20000/` |
| Graph sabit ayarlı test | p10, 20.000 kitap, 28.725 test kullanıcısı, tek ayar | Tamamlandı; `results/pilot/graph/2026-12-15-p10-c20000-test/` |

Her yeni koşu klasöründe README, orijinal çıktılar (`kaggle_original/`), `archive_validation.json` ve hash'lerle eşleşen kaynak kod snapshot'ları bulunur. Logdan ilk devralınan türev dosyalar açık adlarla korundu; orijinal arşivler geldiğinde bunların yerine uydurma veri konmadı.

## Orijinal ZIP'ler

`results/pilot/archives/index.json` her arşivin kaynak dosya adını, Git'te saklanan adını, koşu ID'sini, boyutunu ve SHA-256 değerini listeler. Dört ZIP de değiştirilmeden saklanır:

- `verification_p10_u100.zip`
- `rp3beta_p10_c2000_validation_u1000.zip`
- `rp3beta_p10_c20000_validation_u30029.zip`
- `rp3beta_p10_c20000_test_u28725.zip`

Bunlar deney çıktı arşivleridir; ham Goodreads etkileşimleri veya Parquet veri seti değildir. Yerel Python ortamları ve büyük ham veri Git'e eklenmedi.

## Kontrol ve sonuçlar

### Aynı modelde Spark / broadcast

Koşu `623e34ac-3e40-4f73-9332-6b143764f8d6`: 22.123.742 train satırı ve 1.392.642 kitapla öğrenilen modelin önerileri 100 kullanıcıda karşılaştırıldı. Sıralı öneriler 100/100 eşleşti; overlap=1.0, eksik liste=0, seen sızıntısı=0. Bu örnekte adaptif aday artırma gerekmedi. 100 kullanıcı için sonuç, tüm kullanıcılar adına eşitlik kanıtı değildir.

İlgili CSV'den paired bootstrap ve katalog kapsaması yeniden üretildi. Popular-20k exact önerilerin 981/1000'ini ve hedeflerin 731/1394'ünü kapsıyor. Bu nedenle aday kısıtlaması için “hiçbir şey kaybetmiyor” iddiası kullanılmamalı. ALS–popularity güven aralıkları bu küçük pilotta sıfırı içeriyor.

### RP3beta validation → test

Validation koşusu `f66085e0-7fa8-415a-b3c7-54437e114a28` alpha=0.5, beta=0.6 seçti. `graph_selection.json`, test arşivindeki seçimle birebir eşleşiyor. Test koşusu `5adbc4aa-4d82-41fb-8631-56ea819e0988` yalnız bu ayarı kullandı.

| Test yöntemi, p10 / 28.725 kullanıcı | Recall@10 | MAP@10 |
|---|---:|---:|
| Popülerlik | 0.01004603 | 0.00607127 |
| Saf graph | 0.01569493 | 0.01080445 |
| Graph + popularity fallback | 0.01570963 | 0.01080971 |

Graph+fallback için popularity'ye göre kullanıcı bazlı ortalama fark ve %95 percentile bootstrap aralığı:

- Recall: +0.00566360; [0.00456149, 0.00675967].
- MAP: +0.00473843; [0.00399614, 0.00548831].

İki aralık da sıfırın üstünde. 2.000 paired kullanıcı bootstrap tekrarı, seed=42; hem saf hem fallback graph için dört aralık CSV'den yeniden üretildi. Bunlar sabit model/veri koşulundaki kullanıcı belirsizliğini gösterir; p-value veya yeniden eğitim varyansı değildir. Graph–ALS paired karşılaştırması henüz yapılmadı.

Testte 173 kullanıcı fallback gerektirdi; son listelerin tümü 10 öneri içeriyor. Aday katalog hedeflerin %49,7716'sını kapsıyor; kapsam dışındaki hedefler metrik paydasında tutuluyor. Çalışma p10 üzerinde kısıtlanmış RP3beta varyantıdır; tam veri veya tüm Goodreads grafı için sonuç değildir.

## Yeniden çalıştırma

Kaggle notebook'ları kodu gömülü taşır, ayrıca kod dataset'i gerektirmez. Aynı private `goodreads-als-splits` girdisi bağlanmalıdır. Veri kaynağı ve hesap erişimi olmadan notebook tek başına deneyi yeniden üretemez.

- `kaggle/Goodreads_Dogruluk_Kontrolu.ipynb`: 100 kullanıcı doğrulaması.
- `kaggle/Goodreads_Graph_RP3beta.ipynb`: küçük validation pilotu.
- `kaggle/Goodreads_Graph_RP3beta_20k.ipynb`: 20k validation.
- `kaggle/Goodreads_Graph_RP3beta_Test.ipynb`: validation seçimini gömülü dondurur; tek test ayarı ve paired bootstrap.

Kaydedilmiş deneyi yeniden yürütmek yeni bir koşudur; eski çıktıların üzerine yazmak yerine yeni run ID'siyle ayrı saklanmalıdır. Son test sonuçları yeni ayar seçmek için kullanılmamalı.

## Kontrol kapsamı

Kullanıcı/koşu sayıları, seçim dosyaları, kaynak hash'leri, tüm seçili model ortalamaları, kapsama ve bootstrap aralıkları kontrol edildi. Graph/scoring/istatistik çekirdekleri için 16 yerel birim testi geçti; Kaggle testleri sentetik graph kontrolü de içerir. Bu commit hazırlanırken yeni Spark eğitimi/graph koşusu başlatılmadı; kullanıcının gönderdiği gerçek çıktılar incelendi. Final rapor PDF'i bu aşamada derlenmedi.

## Ekip devri

Kullanıcı, kalan işleri arkadaşının tamamladığını bildirdi. Bu dal bizim doğrulanmış kod, notebook, orijinal arşiv ve graph test sonuçlarımızı teslim eder; aynı deneyleri tekrar başlatmaz. Arkadaşın ek sonuçlarıyla kullanıcı listeleri, zaman ayrımı ve ölçüm kapsamı eşleştirilerek rapora birleştirilmelidir. O ek dosyalar bu dalın arşiv doğrulama kapsamına dahil değildir.
