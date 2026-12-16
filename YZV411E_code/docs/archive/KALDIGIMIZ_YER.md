# Kaldığımız yer — 14 Aralık 2026

Kullanıcının sağladığı altı dosya üzerinden kod, ham JSONL ve üretilmiş rapor parçaları incelendi. Spark deneyleri yeniden çalıştırılmadı. Raporun Kaggle tablo/makro üreten bölümü ayrı çalıştırılarak sonuçlar kontrol edildi; tam PDF derlemesi yapılmadı.

## Doğrulanan sonuçlar

- `results/metrics_kaggle.jsonl`: 31 geçerli kayıt; 12 validation ALS ayarı, 1 validation popularity, 5 eğitim, 13 scoring kaydı.
- Rank 16/32/64 × alpha 1/5/10/40 grid'i tam. Yeni grid'in en yüksek validation MAP@10'u rank 64 / alpha 1: MAP 0.00803, Recall 0.01068. Popularity: MAP 0.00814, Recall 0.01222. Eski rank-128 deneyi bu grid'in dışında.
- Tam veri broadcast: scoring 2233.09 s, Recall 0.00851, MAP 0.00577.
- Tam veri popular-20k: scoring 275.72 s, Recall 0.00854, MAP 0.00579. Eğitim 1843.14 s; eğitim + bu scoring yaklaşık 35.3 dakika. Hazırlık, indirme, dönüşüm ve tuning bu toplama dahil değil.
- Paylaşılan fast-scoring tablosu ham kayıtlardan birebir yeniden üretildi; yeni 29 sayı makrosu `numbers.tex` ile eşleşti. Eksik `tab_tune_grid.tex` üretildi.

## Tamamlandı sayılmaması gereken kontroller

1. **Aynı modelle öneri eşitliği:** %10 Spark ve broadcast ölçümleri ayrı eğitim kayıtlarını izliyor. Parametreler ve seed aynı olsa da ölçümlerin aynı kaydedilmiş modeli kullandığına dair run/model kimliği yok. 13 scoring kaydının hiçbirinde overlap@10 yok. Poetry'de eşit öneri iddiası bu JSONL ile doğrulanamıyor. Yeni kısa kontrol tek eğitim + aynı kullanıcılar + Spark/broadcast/popular yöntemleriyle yapılmalı; model kimliği, overlap ve coverage yazılmalı.
2. **Exact kapsamı:** yeni kod bütün yöntemlerde 200 adayı alıp ardından seen filtresini uyguluyor. 10 uygun kitap kalmayan kullanıcılarda adaptif aday artırma yok; proposal'daki exact top-10 taahhüdü hâlâ eksik. 200 aday sayısı katalog boyutu olan 20k ile karıştırılmamalı.
3. **Deterministik bağ kırma:** numpy `argpartition` aday sınırında eşit puanlı kitapların hangisini alacağını book_id ile belirlemiyor. Sonradan book_id ile sıralama, dışarıda bırakılan eşit puanlı kitapları geri getirmez. NumPy/Spark kayan nokta farkları da kontrol edilmeli.
4. **Bellek:** `--batch-mb` yalnız score matrisini sınırlıyor. Negatif score kopyası ve argpartition'ın tüm indeks matrisi, faktörler, Python kullanıcı listeleri ve eşzamanlı worker'lar ek bellek kullanıyor. `_partition_to_numpy` kullanıcı partition'ının tamamını batch'e bölmeden önce belleğe alıyor. Bu nedenle 256 MB toplam çalışma belleği gibi sunulmamalı.
5. **Ölçüm ve tekrar:** bütün scoring kayıtlarında repeat=0; tekrar varyansı yok. Kullanıcı repartition/cache hazırlığı ana scoring ölçümünün dışında. Popular ilk koşusu katalog aggregation'ını materialize ederken sonraki boyutlar cache'den yararlanabiliyor. Spark önce çalıştırılırsa overlap hesabı sonraki yöntemlerin `seconds` alanına dahil oluyor. Kontrollü zaman ölçümünde kalite/overlap ile retrieval zamanlaması ayrılmalı; cache protokolü kaydedilmeli.
6. **Validation:** popular katalog train verisinden ve cutoff öncesi 62 günden oluşturuluyor; katalog yapımında doğrudan test olayları okunmuyor. Ancak 20k/50k/100k seçimini script test sonuçlarıyla karşılaştırıyor. Nihai boyutun validation döneminde seçildiği ayrıca doğrulanmalı veya validation desteği eklenmeli.
7. **Kapsam:** davranış ağırlıkları için Colab çıktısı henüz yok. LSH sadece kod/poetry aşamasında; finalde vaat edilen LSH karşılaştırması veya gerekçeli kapsam değişikliği tamamlanmalı. 18 kat oran farklı donanımlar + farklı yöntemlerin gözlenen karşılaştırması; saf cluster ölçeklemesi değil.

## Sonraki çalışma

Önce aynı model üzerinde küçük bir kullanıcı örneğinde Spark/broadcast/popular karşılaştırmasını ve adaptif seen filtresini doğrula. Ardından validation'da aday katalog boyutu ve gerekiyorsa ağırlıkları seç; en sonda test ve temel tekrarlar. Mevcut 12 ayarlı grid'i baştan çalıştırmaya gerek yok.

Çalıştırma için bu koddaki PySpark sürümüyle uyumlu ortam ve Parquet split'ler gerekiyor. Bu bilgisayarda veri erişimi kurulmuş değil; güncel Kaggle runner/kod veri seti veya mevcut Colab çalışma sürümü de devralınmalı. Repodaki eski runner yalnız tuning job'u içeriyor; yeni scoring deneylerinin hangi runner ile başlatıldığını tek başına göstermez.

## Dosyalar

`results/metrics_kaggle.jsonl` ve `results/RESULTS_KAGGLE.md` yeni sonuçlar. `src/10_fast_scoring.py` yeni yöntem. `report/make_assets.py` iki sonuç kaynağını ayrı okuyor. `report/generated/` altındaki fast-scoring, tuning-grid ve sayı dosyaları bunlarla uyumlu. Eski `metrics.jsonl` değiştirilmedi. Yeni sonuçları eski laptop tekrarlarının içine birleştirmeyin.

NumPy yeni scoring kodunda doğrudan kullanılıyor; proje ortam tanımına açık bağımlılık olarak eklenmesi, Spark/Java/Python ve BLAS thread sürümlerinin de koşu kayıtlarına yazılması yararlı olacak. Nihai raporda bu OpenAI/Codex incelemesinden kullanılan katkılar varsa AI kullanım açıklaması güncellenmeli.
