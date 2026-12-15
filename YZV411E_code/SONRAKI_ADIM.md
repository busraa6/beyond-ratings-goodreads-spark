# Şimdi ne yapıyoruz?

Hazırlanan notebook: `kaggle/Goodreads_Dogruluk_Kontrolu.ipynb`.

## 1. Önce veri erişimi

Kaggle hesabında Büşra'nın Goodreads notebook'unu aç. Input bölümünde `goodreads-als-splits` veri setine bak. Sayfa veya veri seti erişim istiyorsa Büşra, **veri setinin** paylaşım ayarlarından senin Kaggle kullanıcı adını eklemeli. Notebook'u paylaşmak veri seti erişimini otomatik sağlamıyor. Kaynak: https://www.kaggle.com/docs/notebooks

Bu adımda yeni veri indirme, cluster açma veya 12 ayarlı taramayı yeniden başlatma gerekmiyor. Ham Goodreads verisini herkese açık yayımlamayın.

## 2. Kontrol notebook'u

Kaggle'da yeni bir Python notebook aç ve File → Import Notebook üzerinden bu `.ipynb` dosyasını içe aktar. Notebook özel kalsın. Add Input ile yukarıdaki split veri setini bağla. CPU kullan; GPU gerekmez. Paket kurulumu için Internet açık olmalı.

Önce yalnızca ilk kod hücresini çalıştır. `VERI HAZIR` yazarsa doğru train/test klasörleri bulunmuştur; bu hücre eğitim başlatmaz. `VERI BULUNAMADI` veya izin hatası verirse sonraki hücrelere geçmeden bu mesajı paylaş.

Sonraki hücreler ortamı hazırlar ve doğrulamayı başlatır. Mevcut %10 train split'inin tamamında **bir** rank-32 / alpha-10 modeli eğitilir; 12 ayarlı tarama tekrarlanmaz. Aynı modelde, deterministik seçilmiş 100 kullanıcının Spark ve NumPy önerileri karşılaştırılır. Sadece 100 kullanıcı seçmek, eğitimi yalnız 100 kullanıcıyla yapmak anlamına gelmez. Süre ortam kaynaklarına bağlıdır.

## 3. Ne doğrulanacak?

- Train/test satır ve kullanıcı sayıları kayıtlı %10 split'i ile eşleşiyor mu? Uyuşmazsa eğitim başlamaz.
- Spark tarafında 200 adaydan sonra 10 öneri kalmayan kullanıcılar için aday sayısı artırılır.
- NumPy tarafında raftaki kitaplar seçimden önce çıkarılır; eşit puanda küçük book_id önce gelir.
- Aynı kullanıcılar aynı sıralı 10 kitabı alıyor mu? Örtüşme, eksik öneri ve seen sızıntısı sayılır.
- Model koşu kimliği, kod hash'leri, Python/Java/Spark/NumPy sürümleri ve BLAS thread ayarları kaydedilir.

Bu, önceki `10_fast_scoring.py` dosyasını değiştirmeyen ayrı bir doğrulama adımıdır. İçindeki süreler eski hız tablolarına eklenmemeli; cache, kontrol ve işlem kapsamı farklıdır. İlk aşamada yalnız Spark/broadcast doğrulanır; popular katalog ve LSH karşılaştırması daha sonra, validation ayarı sabitlenerek yapılır.

## 4. Çıktıları geri al

Kaggle çalışma klasörü: `/kaggle/working/verification/results/`.

- `verification_report.json`: özet; `passed` true/false.
- `verification_users.json`: kullanıcı başına öneri karşılaştırması.
- `metrics_verification.jsonl`: eğitim, veri kontrolü ve doğrulama kayıtları.
- `verification.log`: hata dahil tam günlük.
- `code_manifest.json`: gömülü kodun hash'leri.

Kontrol başarısızsa yeniden eğitim başlatma; raporu ve log'u inceleyelim. NumPy/Spark kayan nokta farkları veya retrieval sınırındaki eşit skorlar uyuşmazlık doğurabilir. PASS yalnız kontrol edilen model ve kullanıcı örneğini destekler; bütün veri için eşitlik kanıtı değildir.

## Yerel doğrulama kapsamı

NumPy çekirdeği için beş birim testi geçti: sınırdaki eşit puan, görülen kitapların çıkarılması (235 görülen / 240 katalog kitabı), tamamen tükenen katalog, küçük katalog, kullanıcıları parça parça işleme ve geçersiz faktör kontrolü. Python dosyaları ve notebook kod hücreleri sözdizimi kontrolünden geçti. Bu bilgisayarda PySpark ortamı ve Goodreads split'leri bulunmadığından Spark entegrasyon/gerçek veri koşusu henüz yapılmadı.

CLI alternatifi (hazır Spark ortamında, YZV411E_code içinden):

```bash
METRICS_FILE=metrics_verification.jsonl python src/11_verify_scoring.py --parquet-root /veri/parquet --max-users 100 --check-p10-counts
```
