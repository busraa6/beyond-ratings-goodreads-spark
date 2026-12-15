# Güncel durum ve bir sonraki oturum — 15 Aralık 2026

**Son durum: 20k validation tamamlandı. Şimdi Goodreads_Graph_RP3beta_Test.ipynb ile sabit ayarlı test koşusuna geçiliyor; en sondaki yeni checkpoint bölümü önceki planı günceller.**

Bu dosya güncel devam noktasıdır. KALDIGIMIZ_YER.md, SONRAKI_ADIM.md ve BASLANGIC_KARARI.md önceki hazırlık aşamalarını anlatır. Büşra'nın gönderdiği NEXT_STEPS.md kaynak çalışma listesidir; durumlar aşağıdaki somut çıktılarla güncellenmiştir.

## Tamamlanan işler

| İş | Kapsam / kanıt |
|---|---|
| Büşra'nın yeni Kaggle sonuçlarını devralma | 31 kayıt; 12 ayarlı validation grid'i, %10 ve tam veri hızlı scoring sonuçları; sonuç tablosu ve 29 makro ham kayıtlardan kontrol edildi |
| Aynı modelde Spark/broadcast doğrulaması | %10 split'te 22.123.742 eğitim satırı; 100 test kullanıcısında 100/100 sıralı öneri eşitliği, overlap=1, eksik liste=0, seen sızıntısı=0 |
| Kullanıcı bazlı analiz pilotu | Aynı 100 kullanıcı; paired bootstrap ve popular-20k kapsama analizi. Orijinal ZIP devralındı, hesaplar yeniden üretildi |
| Graph RP3beta pilotu | %10 örneklem, 2.000 aday kitap, son 200 geçmiş kitap, 100 komşu; 1.000 validation kullanıcısında altı alpha/beta denemesi başarıyla tamamlandı |
| Yerel doğruluk kontrolleri | Scoring, kullanıcı metrikleri/bootstrap ve graph çekirdeği için toplam 16 birim testi geçti |

## Sonuçların anlamı

Doğrulama pilotu: Spark ve broadcast aynı 100 kullanıcıya aynı sıralı ilk 10'u verdi. Bu 100 kullanıcının Recall/MAP değerleri tüm %10 veya %100 kullanıcıların sonucu olarak kullanılamaz. Mevcut koşuda hiçbir kullanıcıda 200 aday sınırı aşılmadı; adaptif artırma dalının gerçek veride zorlandığı söylenemez.

Analiz pilotu: ALS-minus-popularity için hem Recall hem MAP %95 bootstrap aralığı sıfırı içeriyor. Bu pilot üstünlük göstermiyor ve eşdeğerlik kanıtı da değil. Popular-20k, 1.000 exact önerinin **981'ini**, 1.394 hedef kitabın **731'ini** kapsıyor. Beş kullanıcıda bazı exact kitaplar aday kataloğun dışında. Dolayısıyla “popüler liste hiçbir şey kaybetmiyor” denmemeli.

Graph validation pilotu: alpha=1, beta=0.6 en iyi ayar. Aynı 1.000 kullanıcıda graph Recall@10=0.0150855, MAP@10=0.0131924; popularity=0.0124465 / 0.00835637. Bu ayarın seçildiği validation grubunun sonucudur; bağımsız test üstünlüğü veya doğrudan ALS karşılaştırması değildir. 26 kullanıcıda popularity fallback gerekli. Grafın 2.000 kitabı validation hedeflerinin %23,784'ünü kapsıyor. Hazırlık 176,86 saniye; similarity oluşturma süreleri bu hazırlık süresinden ayrı.

Sparse grafın 876.145 satır indeksine sahip olması tüm kullanıcılarla eğitim yapıldığı anlamına gelmez: orijinal kullanıcı ID aralığı korunmuştur. Çalışma hâlâ %10 kullanıcı örneklemindedir.

## Sonuç dosyalarının konumu

- `results/metrics_kaggle.jsonl`: Büşra'nın devralınan 31 kaydı.
- `results/verification/2026-12-14/kaggle_original/`: kullanıcıdan gelen orijinal doğrulama ZIP'inin yedi dosyası. Log, Git'in `*.log` kuralına takılmaması için içeriği değiştirilmeden `verification_log.txt` olarak saklandı.
- `results/verification/2026-12-14/archive_validation.json`: arşiv SHA-256, kaynak kod eşleşmesi ve yeniden üretim kontrolü.
- `results/graph/2026-12-14-p10-c2000/`: graph'ın paylaşılan logu, ondan çıkarılan 14 tam JSON kaydı, özet ve hash'i doğrulanan kod snapshot'ları. Dosya adları bunların logdan çıkarıldığını açıkça belirtir.

Graph'ın asıl `graph_rp3b_outputs.zip` arşivi devralındı. Altı orijinal dosya `results/graph/2026-12-14-p10-c2000/kaggle_original/` altında saklandı. 1.000 kullanıcı satırından ortalamalar ve kapsama yeniden hesaplandı; seçilen ayarlar, kod manifesti ve önceki log eşleşti. `archive_validation.json` kontrol kaydıdır.

## Sıradaki adım

1. Doğrulama ve 2k graph ZIP'leri devralındı ve kontrol edildi; bunları yeniden üretmek gerekmiyor.
2. Kaggle'a ayrı notebook olarak `kaggle/Goodreads_Graph_RP3beta_20k.ipynb` dosyasını aktar. Aynı private splits veri setini Add Input ile ekle, paket gerekiyorsa Internet açık olsun. Tamamlanan 2k notebook'u yeniden çalıştırma.
3. Bu yeni notebook `%10 split + 20.000 kitap + tüm uygun validation kullanıcıları` için hazırlanmıştır. Alpha/beta yeniden yalnız validation'da seçilir; test klasörü açılmaz. Hücreleri sırayla çalıştır, hata olursa dur ve logu paylaş.
4. Çıktı ve bellek/coverage kontrollerinden sonra ayarları dondur. Ardından ayrı test koşusunda graph, popularity ve aynı dönemdeki ALS'yi aynı kullanıcılarla kıyasla; kullanıcı başına paired analiz yap.

20k genişletme notebook'u hazır fakat **henüz çalıştırılmadı**. Validation grubunun tamamına geçmek, %100 veriyle çalışma anlamına gelmez.

## Sonra kalan işler

- Graph'ın bağımsız test değerlendirmesi ve ALS ile adil karşılaştırması.
- %10 örneklemde tüm test kullanıcılarına genişletilmiş kalite/kapsama ve paired analiz.
- Tam veri hızlı scoring için iki ek kontrollü tekrar (toplam üç); donanım/cache/protokol aynı tutulmalı.
- %10/%25/%50/%100 runtime eğrisi, cold-start analizi, gerekirse validation'da ALS+popularity karışımı.
- Büşra'nın tamamlandığını bildirdiği Colab ağırlık denemelerinin ham kayıtlarını devralma; aynı deneyi yeniden başlatma.
- Final tablo/grafikler ve rapor. LSH'yi bırakma kararı raporda gerekçeli kapsam değişikliği olarak açıklanmalı.

## Git checkpoint

Önceki checkpoint `0ef6ff5` yerel olarak kaydedildi; orijinal graph arşivi bu kayda ek bir commit ile ekleniyor. Kullanıcının talimatıyla **push sona bırakıldı**. Yerel commit dosyaları kaydeder; push yapılana kadar yeni değişiklikler GitHub web sayfasında görünmez. Ham Goodreads etkileşimleri/Parquet ve çalışma ortamı bu commit'e dahil değildir.

Bu oturumda OpenAI Codex kod hazırlama, test, sonuç inceleme ve dokümantasyona yardımcı oldu. Raporun AI kullanım açıklaması, kullanılan bu katkıları da kapsayacak şekilde yazarlar tarafından güncellenmeli.


## Yeni checkpoint: 20k validation tamamlandı

20.000 kitapla tüm 30.029 validation kullanıcısının altı ayarı tamamlandı. En iyi alpha=0.5, beta=0.6. Graph+popularity Recall=0.0168017, MAP=0.0123666; popularity=0.0122160 / 0.00813908. Orijinal altı çıktı, kullanıcı CSV'sinden yeniden hesaplanan ortalamalar ve kaynak kod hash'leri doğrulandı. Sonuç klasörü: results/graph/2026-12-15-p10-c20000/.

**Artık 20k validation notebook'unu yeniden çalıştırma. Sıradaki dosya: kaggle/Goodreads_Graph_RP3beta_Test.ipynb.** Ayrı notebook'ta aynı input ile çalışır; seçimi gömülü olarak dondurur, testte yeni ayar seçmez. Graf, tüm p10 train dönemiyle yeniden kurulur ve uygun test kullanıcıları değerlendirilir. Graph/popularity için paired bootstrap test sonuçlarından hesaplanır; ALS paired kıyası henüz bu notebook'ta yoktur. Çıktı: graph_rp3b_test_outputs.zip. Test koşusu henüz yapılmadı. Yukarıdaki '20k validation henüz çalıştırılmadı' planı bu yeni checkpoint ile tamamlandı. Push hâlâ sona bırakıldı.
