# Graph RP3beta: ilk pilot

Dosya: `kaggle/Goodreads_Graph_RP3beta.ipynb`. Mevcut doğrulama notebook'unu silmeden, ayrı bir notebook olarak içe aktar. Aynı özel `goodreads-als-splits` veri setini Add Input ile ekle. CPU kullan, Internet paket kurulumu için açık olsun.

Önce tamamlanan doğrulama işinin çıktısını indir. Kaggle'da o notebook'a bir kod hücresi ekleyerek:

```python
import shutil
shutil.make_archive('/kaggle/working/verification_outputs', 'zip', '/kaggle/working/verification/results')
```

Output panelini yenile ve `/kaggle/working/verification_outputs.zip` dosyasını indir. Bu sonuçlar veri setini içermez. İndirdiğin ZIP'i inceleme için paylaş; GitHub'a ham veri, parola veya API anahtarı koyma.

Graph notebook'unda sırasıyla veri kontrolü, ortam kurulumu, kod hazırlama, küçük sentetik graph testleri ve en son validation pilotu çalışır. Veri/ortam/test hücresi başarısızsa sonraki hücreye geçme. Yeni bir graph çalışmasını mevcut uzun iş bitmeden aynı oturumda çalıştırma.

## Bu pilotun kapsamı

- %10 kullanıcı split'i içindeki, 1 Temmuz 2017'den önceki kayıtlar grafı kurar.
- Train döneminin son 62 günündeki en popüler **2.000 kitap** aday katalog olur.
- Kullanıcının train'deki en son **200 farklı kitabı** seçilir, sonra katalogla kesiştirilir. Tam rafı önerileri elemek için ayrıca korunur.
- Kitap–kitap geçişleri 64 satırlık bloklarda hesaplanır; her kaynak kitapta en fazla 100 komşu kalır. Tam 20k × 20k dense matris oluşturulmaz; sparse çarpım yine geçici bellek kullanır.
- α = 0.5/1.0, β = 0/0.3/0.6 validation'da, deterministik seçilmiş 1.000 uygun kullanıcıda karşılaştırılır.
- Saf graph ve graph+popularity fallback ayrı ölçülür. Sıfır graph geçmişi olan uygun kullanıcılar değerlendirmeden çıkarılmaz.
- Aday katalog dışında kalan hedef kitaplar recall paydasında kalır. Böylece aday kısıtının kalite bedeli gizlenmez.
- Validation ayar seçimi graph+popularity MAP değerine göre yapılır. `graph_selection.json` seçilen ayarları, kod hash'lerini ve graf kısıtlarını kaydeder.
- Test klasörü validation koşusunda açılmaz. Test koşusu ayrı komuttur ve kayıtlı seçim/kod eşleşmesini zorunlu kılar; notebook otomatik test çalıştırmaz.

Bu kısıtlanmış RP3beta varyantıdır; tam Goodreads grafındaki standart RP3beta sonucu olarak sunulamaz. Sonuç görmeden daha iyi kalite veya daha düşük süre vaat edilemez. Geçiş/index hazırlığı da ölçülür; “ALS eğitimi yok” ifadesi “maliyet yok” değildir.

## Çıktılar

`graph_rp3b_outputs.zip` içinde `metrics_graph.jsonl`, `graph_validation_report.json`, `graph_validation_users.csv`, `graph_selection.json`, `graph.log`, `code_manifest.json` oluşur. İlk sonuçlardan sonra bellek/kaliteyi değerlendirip **validation aşamasında** 20.000 kitap ve daha geniş kullanıcı grubuna geçilir. Son test ayrı tutulur. ALS karşılaştırması ve final paired significance bu pilotun içinde yapılmış değildir.

## Kaynaklar

RP3beta: Christoffel, Paudel, Newell ve Bernstein, RecSys 2015: https://doi.org/10.1145/2792838.2800180 . Formül/normalizasyon için ders referansı: https://github.com/MaurizioFD/RecSys_Course_AT_PoliMi/blob/master/Recommenders/GraphBased/RP3betaRecommender.py . Bu pilot kodu bağımsız olarak yazıldı; sentetik örneklerde bloklu hesaplama yoğun matris formülüyle karşılaştırılıyor.

Hazırlanan Spark veri akışı, gerçek Goodreads verisi üzerinde henüz çalıştırılmadı. Kaggle pilotunun amacı bu entegrasyonu ve kaynak kullanımını doğrulamaktır. OpenAI Codex kod/deney hazırlığına ve incelemeye yardımcı oldu; sonuçların doğrulanması ve rapor içeriği proje yazarlarının sorumluluğunda.

Yerel sonuç: NumPy 2.5.5 / SciPy 1.18.1 ile altı sentetik test geçti. Bloklu benzerlik, iki alpha ve üç beta ayarında yoğun matris formülüyle eşleşti; eşit skorda komşu seçimi, duplicate kenarların binary olması, boş kullanıcı fallback'i, tam raf filtresi ve sıralama metrikleri kontrol edildi. Bu testler Spark veri hazırlama aşamasının çalıştırıldığı anlamına gelmez.
