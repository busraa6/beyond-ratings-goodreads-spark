# NEXT_STEPS sonrası çalışma kararı

Kaynak: 14 Aralık'ta kullanıcının ilettiği NEXT_STEPS.md. Listede 11_analysis.py ve 12_cold_start.py adları var; bu dosyalar devralınan projede yok ve hazırlanmış oldukları doğrulanmadı. Bunlar çalıştırılabilir mevcut dosyalarmış gibi kullanıcıya komut verilmemeli.

## Seçilen ilk iş: 3 + 4, küçük pilotla

Önceden hazırlanan aynı-model doğrulama notebook'una kullanıcı başına Recall/AP, recent-popularity baseline, eşleşmiş kullanıcı bootstrap güven aralığı ve popular-20k katalog kapsama analizi eklendi. Pilot varsayılanı 100 kullanıcı. Final sonuç için bütün uygun test kullanıcılarına genişletilmesi ve model/coverage kontrolünün geçmesi gerekiyor; 100 kullanıcının sonucu bütün 291 bin kullanıcı adına raporlanmamalı.

Mevcut aggregate JSONL'den anlamlı bir paired significance testi üretilemez; sıfır isabetli kullanıcılar dahil iki yöntemin aynı kullanıcıdaki metrikleri gerekir. Yeni CSV bunu sağlar. Bootstrap kullanıcıları çift olarak yeniden örnekler; model eğitiminin varyansını ölçmez ve p-value olarak adlandırılmaz.

## Sonraki sıra

1. Aynı model Spark/broadcast doğrulaması + 3/4 pilotu. Veri erişimi sağlanmadan gerçek koşu başlamaz.
2. Kontroller geçince bütün %10 test kullanıcılarında kalite/coverage analizi. Candidate boyutu veya model karışımı ayarı test yerine validation'da seçilir. Sonra 1 numaralı tam veri tekrarları: toplam üç koşu, aynı makine ayarları ve ölçüm kapsamı; code/model/run kimlikleriyle.
3. 2 numaralı boyut eğrisi ve 6 numaralı cold-start. %50 split'i ham tarihlerden örneklemekle, full test split'ini filtrelemek bazı katalog/cold-start kurallarında farklı sonuç verebilir; mevcut split kurallarıyla eşdeğerliği kontrol edilmeli.
4. 5 numaralı ALS+popularity karışımı; validation'da seçilirse test bir kez. NEXT_STEPS'e göre weights bitmiş ve yarar sağlamamış; yeni Colab ham çıktısı henüz devralınmadı, yeniden başlatılmamalı.
5. 7 numaralı RP3beta graf modeli, ana deneyleri geciktirmeyen ek pilot olarak. Yalnız top20k kitap ve son200 geçmiş ile sınırlanırsa bu tam Goodreads grafındaki standart yöntemle aynı değil; kısıtlanmış varyant olarak belirtilmeli.
6. Final grafikler, örnek öneriler ve rapor. LSH'yi bırakma kararı NEXT_STEPS'te var; proposal'daki vaat final raporda gerekçeli kapsam değişikliği olarak ele alınmalı, tamamlanmış LSH deneyi gibi sunulmamalı.

## Graph fikrinin değerlendirilmesi

Kullanıcı-kitap etkileşimleri iki parçalı bir graf olarak ele alınabilir. RP3beta, üç adımlı geçişlerden gelen skorları kitap popülerliğiyle yeniden ağırlıklandırır; bu makul bir ek baseline. Kaynak: https://recsys.acm.org/recsys15/session-4b/ ve https://doi.org/10.1145/2792838.2800180 . Yeni yöntemin mutlaka ALS'den iyi veya daha hızlı olacağı önceden söylenemez.

20.000 × 20.000 float32 matrisin yalnız sayısal hücreleri 1.6 GB tutar. Girdi grafı, sparse indeksler, çarpım ara sonuçları ve skor batch'leri ayrıca bellek kullanır. “Eğitim yok” ifadesi “hazırlık/index oluşturma maliyeti yok” anlamına gelmez. Önce küçük bir train-only graf üzerinde doğruluk ve bellek kontrolü, ardından validation seçimi gerekli.

## Kullanıcının şimdi yapacağı

Büşra'nın teyit ettiği veri adresi: https://www.kaggle.com/datasets/busraa6/goodreads-als-splits/ . Eski 404'ün sebebi yalnız linkten saptanamadı. Kendi Kaggle hesabıyla açıldığında içerik görülmeli. Görülmüyorsa Büşra veri setinin paylaşım ayarlarına kullanıcının Kaggle hesabını eklemeli; notebook paylaşımı ayrı bir izin.

Veri erişimi varsa repodaki kaggle/Goodreads_Dogruluk_Kontrolu.ipynb içe aktarılır, Add Input ile split eklenir, yalnız ilk kod hücresi çalıştırılır. `VERI HAZIR` çıkınca sonraki hücrelere geçilir. Notebook çıktılarına verification_user_metrics.csv ve pilot_analysis.json da eklendi.
