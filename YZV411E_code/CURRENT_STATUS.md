# Güncel durum — 15 Aralık 2026

**Graph validation ve bağımsız test tamamlandı. Şimdi aynı kullanıcılarla ALS karşılaştırması eksik.** Yapılan işlerin ayrıntılı kanıtı [EXPERIMENTS.md](EXPERIMENTS.md), orijinal ZIP'ler `results/archives/`, koşu bazlı çıktı ve kaynak snapshot'ları `results/verification/` ve `results/graph/` altında.

## Tamamlandı

1. Büşra'nın 31 Kaggle kaydı, hızlı scoring kodu ve rapor tabloları devralındı; ham sayılarla kontrol edildi.
2. Aynı eğitilmiş modelde Spark/broadcast sıralı top-10, 100 test kullanıcısında birebir eşleşti.
3. Bu 100 kullanıcı için metrik, paired bootstrap ve aday kapsama analizi yeniden üretildi. Bu bir pilot; tüm kullanıcılar adına ALS significance analizi değildir.
4. RP3beta küçük pilotu: p10, 2k kitap, 1.000 validation kullanıcısı, altı ayar.
5. RP3beta geniş validation: p10, 20k kitap, tüm 30.029 uygun validation kullanıcısı, altı ayar. Seçilen alpha=0.5, beta=0.6.
6. RP3beta test: aynı seçim dondurularak tüm 28.725 p10 test kullanıcısında tek ayar çalıştırıldı. Graph/popularity paired bootstrap aralıkları sıfırın üstünde; kod ve çıktı doğrulandı.
7. Dört orijinal ZIP ve checksum dizini yerel Git'e eklendi; hazırlık ve sonuçlar commit'lerle korunuyor. Push kullanıcı talimatıyla sona bırakıldı.

## Son test sonucu

| Yöntem | Recall@10 | MAP@10 |
|---|---:|---:|
| Popularity | 0.01004603 | 0.00607127 |
| Raw graph | 0.01569493 | 0.01080445 |
| Graph + popularity fallback | 0.01570963 | 0.01080971 |

Bu tablo yalnız p10 warm-start test grubuna aittir. 173 kullanıcıda fallback gerekli; final listelerin hepsi 10 kitap. Test sonucundan yeni parametre seçilmeyecek. Eski tüm-veri ALS kayıtları ayrı deneydir; graph için henüz %100 veri sonucu yok.

## Sıradaki öncelik

**ALS–graph–popularity karşılaştırmasını aynı kullanıcılarla tamamlamak.**

- ALS ayarı mevcut validation kayıtlarından, test sonucuna göre değiştirilmeden seçilecek. Eski en iyi rank-128/alpha-5 ayarı yeni rank-16/32/64 grid'inde yoktu; yalnız yeni grid'e bakıp eski sonucu yok saymayacağız.
- Aynı 28.725 kullanıcıda ALS kullanıcı başına Recall/AP ve öneri coverage çıktısı alınacak.
- Saklanan graph test CSV'siyle kullanıcı ID'si üzerinden eşleşmiş farklar ve güven aralıkları hesaplanacak.
- Mevcut graph testini, 12 ayarlı ALS grid'ini ve küçük doğrulama pilotunu baştan çalıştırmak gerekmiyor.

## Sonra kalan işler, önem sırasıyla

1. Tam veri hızlı scoring için iki ek kontrollü tekrar; toplam üç koşudan ortalama/std. CPU/BLAS/cache/timing kapsamı kaydedilmeli. Aynı model ve donanım ölçümlerini karıştırmama.
2. %10/%25/%50/%100 süre eğrisi. %50 için full split'ten kullanıcı örneklenirse test hedefleri yeni train kitabı kataloğuna yeniden filtrelenmeli; yalnız satır azaltmak yeterli değil. Bu sıcak kullanıcı eğrisi cold-start analizinin yerine geçmez.
3. Cold-start popularity değerlendirmesi. Hazır warm-start train/test split'leri soğuk kullanıcı hedeflerini içermeyebilir; gerekli ham Parquet/ayrı hedefler devralınmalı.
4. İkincil model işleri: gerekliyse validation'da ALS+popularity karışımı. Büşra'nın bitirdiğini söylediği Colab davranış ağırlığı denemelerinin ham kayıtlarını al; aynı deneyi gereksiz tekrar başlatma.
5. Başlık/tür içeren örnek öneriler, son tablolar/grafikler ve final rapor. LSH kapsam değişikliği ile kısıtlanmış graph varyantı açıkça anlatılmalı.
6. Kullanıcının istediği son aşamada tüm yerel commit'leri GitHub'a push etmek. Şu an yeni commit'ler yereldir; GitHub web görünümü henüz güncellenmedi.

## Çalışma notları

`NEXT_STEPS.md`, `KALDIGIMIZ_YER.md`, `SONRAKI_ADIM.md`, `BASLANGIC_KARARI.md` ve eski notebook girişleri önceki hazırlık aşamalarını belgeleyen kaynaklardır; güncel yapılacaklar bu dosyada. Tamamlanmış test notebook'unu yeniden çalıştırmak sıradaki görev değildir.

Ham Goodreads verisi ve yerel Python ortamları Git'e eklenmedi. Orijinal arşivler çıktı dosyaları içerir. Kaynak kod snapshot'ları ve manifest'ler, hangi sürümle hangi deneyin yapıldığını gösterir. OpenAI Codex kod/test/analiz ve belge hazırlığına yardımcı oldu; final AI kullanım açıklaması bu katkıları kapsamalı.
