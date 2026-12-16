# Güncel durum — 15 Aralık 2026

**Bizim graph validation/test ve doğrulama çalışmaları tamamlandı. Kullanıcı, kalan işleri arkadaşının tamamladığını bildirdi; bu dalın kod ve sonuçları GitHub’a teslim ediliyor.** Yapılan işlerin ayrıntılı kanıtı [EXPERIMENTS.md](EXPERIMENTS.md), orijinal ZIP'ler `results/archives/`, koşu bazlı çıktı ve kaynak snapshot'ları `results/verification/` ve `results/graph/` altında.

## Tamamlandı

1. Büşra'nın 31 Kaggle kaydı, hızlı scoring kodu ve rapor tabloları devralındı; ham sayılarla kontrol edildi.
2. Aynı eğitilmiş modelde Spark/broadcast sıralı top-10, 100 test kullanıcısında birebir eşleşti.
3. Bu 100 kullanıcı için metrik, paired bootstrap ve aday kapsama analizi yeniden üretildi. Bu bir pilot; tüm kullanıcılar adına ALS significance analizi değildir.
4. RP3beta küçük pilotu: p10, 2k kitap, 1.000 validation kullanıcısı, altı ayar.
5. RP3beta geniş validation: p10, 20k kitap, tüm 30.029 uygun validation kullanıcısı, altı ayar. Seçilen alpha=0.5, beta=0.6.
6. RP3beta test: aynı seçim dondurularak tüm 28.725 p10 test kullanıcısında tek ayar çalıştırıldı. Graph/popularity paired bootstrap aralıkları sıfırın üstünde; kod ve çıktı doğrulandı.
7. Dört orijinal ZIP ve checksum dizini yerel Git'e eklendi; hazırlık ve sonuçlar commit'lerle korunuyor. Kullanıcı artık bu çalışmaların GitHub’a push edilmesini istedi.

## Son test sonucu

| Yöntem | Recall@10 | MAP@10 |
|---|---:|---:|
| Popularity | 0.01004603 | 0.00607127 |
| Raw graph | 0.01569493 | 0.01080445 |
| Graph + popularity fallback | 0.01570963 | 0.01080971 |

Bu tablo yalnız p10 warm-start test grubuna aittir. 173 kullanıcıda fallback gerekli; final listelerin hepsi 10 kitap. Test sonucundan yeni parametre seçilmeyecek. Eski tüm-veri ALS kayıtları ayrı deneydir; graph için henüz %100 veri sonucu yok.

## Ekip devri ve yayınlama

Kullanıcının son bilgisine göre önceki kalan işler (ALS karşılaştırması, tekrarlar, boyut eğrisi, cold-start ve rapor işleri) arkadaşının çalışmasında tamamlandı. Bunları yeniden başlatmıyoruz. Arkadaşın bu sonuç dosyaları bu dalda bağımsız olarak incelenmiş değildir; buradaki doğrulanmış graph ve pilot kayıtları ayrı, açık kapsamlarla teslim ediliyor.

Sıradaki iş deney yapmak yerine ekip sonuçlarını birleştirmek ve rapora taşımak. Karşılaştırmada kullanıcı listesi, zaman ayrımı ve süre kapsamları uyuşuyorsa ek bir deney zorunlu değil. Ekip sonuçları incelenirken somut bir boşluk bulunursa yalnız o kısım tamamlanır.

Paylaşım dalı: codex/goodreads-checkpoint-20261215. Ana dalın veya arkadaşın commit’lerinin üzerine force-push yapılmaz. Bu dalın GitHub’da paylaşılması, ana dala otomatik merge edildiği anlamına gelmez.

## Çalışma notları

`NEXT_STEPS.md`, `KALDIGIMIZ_YER.md`, `SONRAKI_ADIM.md`, `BASLANGIC_KARARI.md` ve eski notebook girişleri önceki hazırlık aşamalarını belgeleyen kaynaklardır; güncel yapılacaklar bu dosyada. Tamamlanmış test notebook'unu yeniden çalıştırmak sıradaki görev değildir.

Ham Goodreads verisi ve yerel Python ortamları Git'e eklenmedi. Orijinal arşivler çıktı dosyaları içerir. Kaynak kod snapshot'ları ve manifest'ler, hangi sürümle hangi deneyin yapıldığını gösterir. OpenAI Codex kod/test/analiz ve belge hazırlığına yardımcı oldu; final AI kullanım açıklaması bu katkıları kapsamalı.
